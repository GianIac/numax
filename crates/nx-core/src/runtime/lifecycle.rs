use super::{HostState, http};
use super::{Runtime, ShutdownSignal, wait_for_shutdown_signal};
use crate::remote_events::RemoteEvents;
use anyhow::{Context, Result, ensure};
use std::{future::Future, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};
use wasmtime::{ExternType, Instance, Module, Store, TypedFunc, ValType};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
static COMPILER_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);

mod network;
mod timer;
use timer::GuestTimer;

enum GuestCall {
    Http(TypedFunc<u32, ()>, http::Job),
    Network(&'static str, TypedFunc<u32, ()>, Vec<u8>),
    Remote(TypedFunc<u32, ()>, u32),
    Tick(TypedFunc<u64, ()>, u64),
}

impl GuestCall {
    fn name(&self) -> &'static str {
        match self {
            Self::Http(..) => "on_request",
            Self::Remote(..) => "on_remote_op",
            Self::Tick(..) => "on_tick",
            Self::Network(name, ..) => name,
        }
    }

    async fn invoke(self, store: &mut Store<HostState>) -> anyhow::Result<()> {
        match self {
            Self::Http(function, job) => return job.invoke(function, store).await,
            Self::Network(_, function, bytes) => {
                let len = bytes.len() as u32;
                store.data_mut().callback_bytes = Some(bytes);
                let result = function.call_async(&mut *store, len).await;
                store.data_mut().callback_bytes = None;
                result
            }
            Self::Remote(function, kind) => function.call_async(store, kind).await,
            Self::Tick(function, elapsed) => function.call_async(store, elapsed).await,
        }
        .map_err(|error| anyhow::anyhow!("{error}"))
    }
}

struct RemoteCallback {
    function: TypedFunc<u32, ()>,
    key: String,
}

impl RemoteCallback {
    async fn resolve(instance: &Instance, store: &mut Store<HostState>) -> Result<Option<Self>> {
        if instance.get_export(&mut *store, "on_remote_op").is_none()
            && instance
                .get_export(&mut *store, "nx_remote_op_key")
                .is_none()
        {
            return Ok(None);
        }
        let function = instance
            .get_typed_func::<u32, ()>(&mut *store, "on_remote_op")
            .map_err(|error| anyhow::anyhow!("expected on_remote_op: (i32) -> (): {error}"))?;
        let descriptor = instance
            .get_typed_func::<(), u64>(&mut *store, "nx_remote_op_key")
            .map_err(|error| anyhow::anyhow!("expected nx_remote_op_key: () -> i64: {error}"))?
            .call_async(&mut *store, ())
            .await
            .map_err(|error| anyhow::anyhow!("nx_remote_op_key failed: {error}"))?;
        let pointer = (descriptor >> 32) as usize;
        let length = descriptor as u32 as usize;
        ensure!(length <= 8192, "remote operation filter exceeds 8192 bytes");
        let memory = instance
            .get_memory(&mut *store, "memory")
            .context("missing guest memory")?;
        let bytes = memory
            .data(store)
            .get(
                pointer
                    ..pointer
                        .checked_add(length)
                        .context("invalid filter length")?,
            )
            .context("remote operation filter outside guest memory")?;
        let key = std::str::from_utf8(bytes).context("remote operation filter must be UTF-8")?;
        ensure!(
            !key.starts_with(crate::host_api::crdt::RESERVED_PREFIX),
            "reserved remote operation filter"
        );
        Ok(Some(Self {
            function,
            key: key.to_owned(),
        }))
    }
}

pub(super) struct ReactiveModule {
    http: Option<http::Dispatcher>,
    pause: mpsc::Sender<Pause>,
    stop: Option<oneshot::Sender<()>>,
    worker: JoinHandle<Result<()>>,
    module_id: String,
    events: RemoteEvents,
}

struct Pause {
    acknowledged: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

struct PreparedGuest {
    store: Store<HostState>,
    shutdown: TypedFunc<(), ()>,
    callback: Option<RemoteCallback>,
    timer: Option<GuestTimer>,
    network: network::Callbacks,
    request: Option<TypedFunc<u32, ()>>,
}

fn validate_reload_exports(module: &Module, serving: bool) -> Result<()> {
    fn signature(
        mut actual: impl ExactSizeIterator<Item = ValType>,
        expected: Option<ValType>,
    ) -> bool {
        actual.len() == usize::from(expected.is_some())
            && expected
                .is_none_or(|expected| actual.next().is_some_and(|ty| ValType::eq(&ty, &expected)))
    }
    let has = |name| module.get_export(name).is_some();
    for (name, required, param, result) in [
        ("init", true, None, None),
        ("shutdown", true, None, None),
        (
            "on_remote_op",
            has("nx_remote_op_key"),
            Some(ValType::I32),
            None,
        ),
        (
            "nx_remote_op_key",
            has("on_remote_op"),
            None,
            Some(ValType::I64),
        ),
        (
            "on_tick",
            has("nx_tick_period_ms"),
            Some(ValType::I64),
            None,
        ),
        (
            "nx_tick_period_ms",
            has("on_tick"),
            None,
            Some(ValType::I32),
        ),
        ("on_peer_connected", false, Some(ValType::I32), None),
        ("on_peer_disconnected", false, Some(ValType::I32), None),
        (
            "on_message",
            has("nx_message_topic"),
            Some(ValType::I32),
            None,
        ),
        (
            "nx_message_topic",
            has("on_message"),
            None,
            Some(ValType::I64),
        ),
    ]
    .into_iter()
    .chain(serving.then_some(("on_request", true, Some(ValType::I32), None)))
    {
        let export = module.get_export(name);
        if export.is_none() && !required {
            continue;
        }
        let Some(ExternType::Func(function)) = export else {
            anyhow::bail!("missing or invalid function export {name}");
        };
        ensure!(
            signature(function.params(), param) && signature(function.results(), result),
            "invalid signature for {name}"
        );
    }
    if serving || has("on_remote_op") || has("on_message") {
        ensure!(
            matches!(module.get_export("memory"), Some(ExternType::Memory(memory)) if !memory.is_64() && !memory.is_shared()),
            "missing or invalid wasm32 memory export"
        );
    }
    Ok(())
}

impl ReactiveModule {
    pub(super) async fn stop(mut self, budget: Duration) -> Result<()> {
        if let Some(http) = &self.http {
            http.pause();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.events.close();
        match timeout(budget, &mut self.worker).await {
            Ok(result) => result.context("reactive task failed")?,
            Err(_) => {
                self.worker.abort();
                let _ = (&mut self.worker).await;
                anyhow::bail!("module {}: shutdown timed out", self.module_id)
            }
        }
    }
}

impl Drop for ReactiveModule {
    fn drop(&mut self) {
        self.events.close();
        self.worker.abort();
    }
}

impl Runtime {
    pub async fn start_http_guest(&mut self, bytes: &[u8]) -> Result<http::Dispatcher> {
        self.start_guest(bytes, STARTUP_TIMEOUT, true).await?;
        self.reactive
            .as_ref()
            .and_then(|module| module.http.clone())
            .context("missing on_request")
    }

    /// Run the configured reactive module until a process signal, then let
    /// runtime shutdown finalize its guest before stopping the node services.
    pub async fn run_reactive(&mut self, bytes: &[u8]) -> Result<()> {
        self.run_reactive_until(bytes, wait_for_shutdown_signal())
            .await
    }

    async fn run_reactive_until(
        &mut self,
        bytes: &[u8],
        stop: impl Future<Output = ShutdownSignal>,
    ) -> Result<()> {
        tokio::pin!(stop);
        tokio::select! {
            biased;
            _ = &mut stop => return Ok(()),
            result = self.start_reactive(bytes, STARTUP_TIMEOUT) => result?,
        }
        stop.await;
        Ok(())
    }

    async fn start_reactive(&mut self, bytes: &[u8], budget: Duration) -> Result<()> {
        self.start_guest(bytes, budget, false).await
    }

    pub async fn start_reactive_guest(&mut self, bytes: &[u8]) -> Result<()> {
        self.start_reactive(bytes, STARTUP_TIMEOUT).await
    }

    async fn start_guest(&mut self, bytes: &[u8], budget: Duration, serving: bool) -> Result<()> {
        ensure!(self.reactive.is_none(), "reactive module already active");
        let module_id = self.config.module_id.clone();
        let startup = async {
            let compiled = self.compile_reactive(bytes).await?;
            self.prepare_guest(compiled, serving).await
        };
        let guest = timeout(budget, startup)
            .await
            .with_context(|| format!("module {module_id}: initialization timed out"))?
            .with_context(|| format!("module {module_id}: reactive startup failed"))?;
        self.activate_guest(guest, None);
        Ok(())
    }

    async fn compile_reactive(&self, bytes: &[u8]) -> Result<(Module, String)> {
        let slot = COMPILER_SLOT
            .acquire()
            .await
            .context("reactive compiler closed")?;
        let bytes = bytes.to_owned();
        let executor = self.executor.clone();
        let (finished, compiled) = oneshot::channel();
        std::thread::Builder::new()
            .name("nx-reactive-compile".into())
            .spawn(move || {
                let _slot = slot;
                if !finished.is_closed() {
                    let _ = finished.send(executor.compile(&bytes));
                }
            })
            .context("start reactive compiler")?;
        compiled.await.context("reactive compiler stopped")?
    }

    async fn prepare_guest(
        &self,
        compiled: (Module, String),
        serving: bool,
    ) -> Result<PreparedGuest> {
        let (mut store, instance, _) = self
            .executor
            .instantiate(compiled, &self.config.module_id)
            .await?;
        let init = instance
            .get_typed_func::<(), ()>(&mut store, "init")
            .map_err(|error| anyhow::anyhow!("expected init: () -> (): {error}"))?;
        let shutdown = instance
            .get_typed_func::<(), ()>(&mut store, "shutdown")
            .map_err(|error| anyhow::anyhow!("expected shutdown: () -> (): {error}"))?;
        let callback = RemoteCallback::resolve(&instance, &mut store).await?;
        let timer = GuestTimer::resolve(&instance, &mut store).await?;
        let network = network::Callbacks::resolve(&instance, &mut store).await?;
        let request = if serving {
            instance
                .get_memory(&mut store, "memory")
                .context("missing HTTP memory")?;
            let function = instance
                .get_typed_func::<u32, ()>(&mut store, "on_request")
                .map_err(|error| anyhow::anyhow!("expected on_request: (i32) -> (): {error}"))?;
            Some(function)
        } else {
            None
        };
        init.call_async(&mut store, ())
            .await
            .map_err(|error| anyhow::anyhow!("init failed: {error}"))?;
        Ok(PreparedGuest {
            store,
            shutdown,
            callback,
            timer,
            network,
            request,
        })
    }

    /// Replace the active guest. Cancellation is terminal for this operation: the
    /// caller must proceed to node shutdown, not resume serving independently.
    pub async fn reload_reactive_guest(&mut self, bytes: &[u8]) -> Result<Option<anyhow::Error>> {
        let old = self
            .reactive
            .as_ref()
            .context("no running reactive guest")?;
        ensure!(!old.worker.is_finished(), "no running reactive guest");
        let http = old.http.clone();
        let compiled = timeout(STARTUP_TIMEOUT, self.compile_reactive(bytes))
            .await
            .context("reload compilation timed out")??;
        validate_reload_exports(&compiled.0, http.is_some())
            .context("reload export validation failed")?;
        let sender = http.as_ref().and_then(http::Dispatcher::pause);
        let (acknowledged, paused) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        let pause = async {
            old.pause
                .send(Pause {
                    acknowledged,
                    resume: resumed,
                })
                .await
                .map_err(|_| anyhow::anyhow!("reactive worker is no longer running"))?;
            paused
                .await
                .context("reactive worker stopped before pausing")
        };
        let attempt = match timeout(CALLBACK_TIMEOUT * 2, pause).await {
            Ok(Ok(())) => timeout(
                STARTUP_TIMEOUT,
                self.prepare_guest(compiled, http.is_some()),
            )
            .await
            .context("replacement startup timed out")
            .and_then(|result| result)
            .context("replacement startup failed; guest effects are not rolled back"),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(anyhow::anyhow!("reactive worker did not pause in time")),
        };
        let guest = match attempt {
            Ok(guest) => guest,
            Err(error) => {
                if let (Some(http), Some(sender)) = (&http, sender) {
                    http.resume(sender);
                }
                let _ = resume.send(());
                return Err(error);
            }
        };
        let old = self
            .reactive
            .take()
            .context("reactive guest disappeared during reload")?;
        let warning = old.stop(CALLBACK_TIMEOUT).await.err();
        self.activate_guest(guest, http);
        Ok(warning)
    }

    fn activate_guest(&mut self, guest: PreparedGuest, http: Option<http::Dispatcher>) {
        let PreparedGuest {
            mut store,
            shutdown,
            callback,
            timer,
            network,
            request,
        } = guest;
        let module_id = self.config.module_id.clone();
        let (stop, mut stopped) = oneshot::channel();
        let (pause, mut pauses) = mpsc::channel::<Pause>(1);
        let events = self
            .sync_manager
            .as_ref()
            .map(|manager| manager.remote_events.clone())
            .unwrap_or_default();
        let subscription =
            callback.map(|callback| (events.subscribe(callback.key), callback.function));
        let worker_events = events.clone();
        let mut network_receiver = events.subscribe_network(network.filter.clone());
        let mut timer = timer.map(GuestTimer::start);
        let guest_id = module_id.clone();
        let (http, mut requests) = match http {
            Some(http) => {
                let (sender, receiver) = mpsc::channel(http::QUEUE);
                http.resume(sender);
                (http, receiver)
            }
            None => http::Dispatcher::channel(),
        };
        let http = request.as_ref().map(|_| http);
        let worker_http = http.clone();
        let worker = tokio::spawn(async move {
            let mut subscription = subscription;
            let mut prefer_http = false;
            let graceful = loop {
                let event = async {
                    tokio::select! {
                        call = async {
                            let (receiver, function) = subscription.as_mut()?;
                            Some((function.clone(), receiver.recv().await?))
                        }, if subscription.is_some() => call.map(|(function, kind)| GuestCall::Remote(function, kind)),
                        call = GuestTimer::next(&mut timer), if timer.is_some() => Some(call),
                        call = async { network.call(network_receiver.as_mut()?.recv().await?) }, if network_receiver.is_some() => call,
                        else => std::future::pending().await,
                    }
                };
                let next = async {
                    let receive = async {
                        let function = request.as_ref()?;
                        Some(GuestCall::Http(function.clone(), requests.recv().await?))
                    };
                    if prefer_http {
                        tokio::select! { biased; call = receive, if request.is_some() => call, call = event => call }
                    } else {
                        tokio::select! { biased; call = event => call, call = receive, if request.is_some() => call }
                    }
                };
                let call = tokio::select! {
                    biased;
                    stop = &mut stopped => break stop.is_ok(),
                    Some(mut pause) = pauses.recv() => {
                        if pause.resume.try_recv().is_ok() {
                            continue;
                        }
                        if let Some(http) = &worker_http {
                            http.discard_paused(&mut requests);
                        }
                        let _ = pause.acknowledged.send(());
                        tokio::select! {
                            biased;
                            stop = &mut stopped => break stop.is_ok(),
                            resume = pause.resume => if resume.is_err() { break stopped.await.is_ok(); },
                        }
                        continue;
                    }
                    call = next => match call { Some(call) => call, None => break stopped.await.is_ok() },
                };
                let name = call.name();
                prefer_http = !matches!(call, GuestCall::Http(..));
                let result = if prefer_http {
                    timeout(CALLBACK_TIMEOUT, call.invoke(&mut store)).await
                } else {
                    Ok(call.invoke(&mut store).await)
                };
                let error = match result {
                    Ok(Ok(())) => continue,
                    Ok(Err(error)) => anyhow::anyhow!("module {guest_id}: {name} failed: {error}"),
                    Err(_) => anyhow::anyhow!("module {guest_id}: {name} timed out"),
                };
                worker_events.close();
                tracing::error!(module_id = %guest_id, callback = name, %error, "reactive module stopped");
                return Err(error);
            };
            drop(requests);
            if graceful {
                shutdown.call_async(&mut store, ()).await.map_err(|error| {
                    anyhow::anyhow!("module {guest_id}: shutdown failed: {error}")
                })?;
            }
            Ok(())
        });
        tracing::info!(%module_id, "reactive module ready");
        self.reactive = Some(ReactiveModule {
            http,
            pause,
            stop: Some(stop),
            worker,
            module_id,
            events,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::RuntimeConfig;
    use std::sync::mpsc;

    const STATEFUL: &[u8] = br#"(module
        (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
        (memory (export "memory") 1) (data (i32.const 0) "done")
        (func (export "init")
            (i32.store8 (i32.const 4) (i32.add (i32.load8_u (i32.const 4)) (i32.const 1))))
        (func (export "shutdown")
            (if (i32.ne (i32.load8_u (i32.const 4)) (i32.const 1)) (then unreachable))
            (drop (call $set (i32.const 0) (i32.const 4) (i32.const 4) (i32.const 1)))
            (i32.store8 (i32.const 4) (i32.const 2))))"#;

    fn runtime() -> (tempfile::TempDir, Runtime) {
        let directory = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(RuntimeConfig {
            datastore_path: directory.path().into(),
            enable_wasi: false,
            ..RuntimeConfig::default()
        })
        .unwrap();
        (directory, runtime)
    }

    async fn pause_exclusive_flush(
        runtime: &Runtime,
    ) -> (mpsc::Sender<()>, std::thread::JoinHandle<bool>) {
        let store = runtime.store.clone();
        let (reached, paused) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        let (release, released) = mpsc::channel();
        store.pause_next_flush(reached, wait);
        let flush = std::thread::spawn(move || {
            store.acquire_write_lease().unwrap().flush().unwrap();
        });
        let (ready, started) = oneshot::channel();
        let watchdog = std::thread::spawn(move || {
            paused.recv_timeout(STARTUP_TIMEOUT).unwrap();
            ready.send(()).unwrap();
            // Release even if synchronous guest I/O blocks the only Tokio worker.
            let progressed = released.recv_timeout(STARTUP_TIMEOUT).is_ok();
            resume.send(()).unwrap();
            flush.join().unwrap();
            progressed
        });
        started.await.unwrap();
        (release, watchdog)
    }

    fn writing_guest(hook: &str) -> String {
        let write = |name| if hook == name { "call $write" } else { "" };
        format!(
            r#"(module
            (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (data (i32.const 0) "pending")
            (data (i32.const 16) "\01\c8\00\00\00\00\00\00\00")
            (func $write (drop (call $set (i32.const 0) (i32.const 7) (i32.const 0) (i32.const 7))))
            (func (export "init") {})
            (func (export "shutdown") {})
            (func (export "on_request") (param i32)
                {}
                (drop (call $reply (i32.const 16) (i32.const 9)))))"#,
            write("init"),
            write("shutdown"),
            write("on_request")
        )
    }

    #[tokio::test]
    async fn stalled_kv_write_preserves_http_deadline_and_final_flush_order() {
        let (directory, mut runtime) = runtime();
        let dispatch = runtime
            .start_http_guest(writing_guest("on_request").as_bytes())
            .await
            .unwrap();
        let (release, watchdog) = pause_exclusive_flush(&runtime).await;
        let before = runtime.store.completed_flushes();
        let request = dispatch
            .admit(
                "POST",
                "/",
                &[],
                tokio::time::Instant::now() + STARTUP_TIMEOUT,
            )
            .unwrap();
        let answer = timeout(CALLBACK_TIMEOUT * 2, request.dispatch()).await;
        assert!(
            matches!(answer, Ok(Err(504))),
            "stalled callback failed to time out"
        );
        assert!(runtime.store.active_flush().is_some());
        assert_eq!(runtime.executor.kv_slot.available_permits(), 0);
        assert!(matches!(
            dispatch.admit(
                "GET",
                "/",
                &[],
                tokio::time::Instant::now() + STARTUP_TIMEOUT
            ),
            Err(503)
        ));
        let error = runtime
            .shutdown_with_timeout(Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("shutdown timed out"));
        assert!(runtime.final_flush.is_none());
        release.send(()).unwrap();
        assert!(watchdog.join().unwrap());
        runtime.shutdown().await.unwrap();
        assert_eq!(runtime.store.completed_flushes(), before + 2);
        drop(runtime);
        let reopened = nx_store::Store::open(directory.path()).unwrap();
        assert_eq!(
            reopened.get(b"pending").unwrap().as_deref(),
            Some(&b"pending"[..])
        );
    }

    #[tokio::test]
    async fn stalled_kv_shutdown_warns_and_replacement_serves_without_replaying_waiters() {
        let (_directory, mut runtime) = runtime();
        let dispatch = runtime
            .start_http_guest(writing_guest("shutdown").as_bytes())
            .await
            .unwrap();
        let replacement = writing_guest("");
        runtime.executor.compile(replacement.as_bytes()).unwrap();
        let (release, watchdog) = pause_exclusive_flush(&runtime).await;
        let warning = runtime
            .reload_reactive_guest(replacement.as_bytes())
            .await
            .unwrap()
            .unwrap();
        assert!(warning.to_string().contains("shutdown timed out"));
        assert!(runtime.store.active_flush().is_some());
        let reply = dispatch
            .admit(
                "GET",
                "/",
                &[],
                tokio::time::Instant::now() + STARTUP_TIMEOUT,
            )
            .unwrap()
            .dispatch()
            .await
            .unwrap();
        assert_eq!(reply.response.status, 200);
        assert_eq!(runtime.executor.kv_slot.available_permits(), 0);

        // A second write waiting for the slot must not survive cancellation.
        let waiting = br#"(module
            (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "queued")
            (func (export "run") (drop (call $set (i32.const 0) (i32.const 6) (i32.const 0) (i32.const 6)))))"#;
        runtime.executor.compile(waiting).unwrap();
        assert!(
            timeout(Duration::from_millis(100), runtime.run_module(waiting))
                .await
                .is_err()
        );
        release.send(()).unwrap();
        assert!(watchdog.join().unwrap());
        runtime.shutdown().await.unwrap();
        assert!(runtime.store.exists(b"pending").unwrap());
        assert!(!runtime.store.exists(b"queued").unwrap());
    }

    #[tokio::test]
    async fn shutdown_cancels_reload_while_waiting_for_active_kv_callback() {
        let (_directory, mut runtime) = runtime();
        let dispatch = runtime
            .start_http_guest(writing_guest("on_request").as_bytes())
            .await
            .unwrap();
        let replacement = writing_guest("");
        runtime.executor.compile(replacement.as_bytes()).unwrap();
        let (release, watchdog) = pause_exclusive_flush(&runtime).await;
        let admit = || {
            dispatch.admit(
                "GET",
                "/",
                &[],
                tokio::time::Instant::now() + STARTUP_TIMEOUT,
            )
        };
        let active = tokio::spawn(admit().unwrap().dispatch());
        timeout(CALLBACK_TIMEOUT, async {
            while runtime.executor.kv_slot.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::select! {
            result = runtime.reload_reactive_guest(replacement.as_bytes()) => panic!("unexpected reload: {result:?}"),
            () = async {
                while admit().is_ok() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        assert!(!active.is_finished());
        release.send(()).unwrap();
        runtime.shutdown().await.unwrap();
        assert!(watchdog.join().unwrap());
        assert_eq!(active.await.unwrap().unwrap().response.status, 200);
        assert!(matches!(admit(), Err(503)));
        assert!(runtime.store.exists(b"pending").unwrap());
    }

    #[tokio::test]
    async fn shutdown_during_stalled_reload_never_publishes_the_replacement() {
        for (old, new) in [("", "init"), ("shutdown", "")] {
            let (_directory, mut runtime) = runtime();
            let dispatch = runtime
                .start_http_guest(writing_guest(old).as_bytes())
                .await
                .unwrap();
            let replacement = writing_guest(new);
            let (release, watchdog) = pause_exclusive_flush(&runtime).await;
            let slot = runtime.executor.kv_slot.clone();
            tokio::select! {
                result = runtime.reload_reactive_guest(replacement.as_bytes()) => panic!("unexpected reload: {result:?}"),
                () = async {
                    while slot.available_permits() != 0 {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
            assert!(matches!(
                dispatch.admit(
                    "GET",
                    "/",
                    &[],
                    tokio::time::Instant::now() + STARTUP_TIMEOUT
                ),
                Err(503)
            ));
            let release_flush = async {
                tokio::task::yield_now().await;
                release.send(()).unwrap();
            };
            let (shutdown, ()) = tokio::join!(runtime.shutdown(), release_flush);
            shutdown.unwrap();
            assert!(watchdog.join().unwrap());
            assert!(runtime.reactive.is_none());
            assert!(runtime.store.exists(b"pending").unwrap());
        }
    }

    async fn exercise_reload_cache(phases: [usize; 5]) {
        let (_directory, mut runtime) = runtime();
        let guest = |id: usize, init: &str, signature: &str| {
            format!(
                r#"(module
                (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "\01\c8\00\00\00\04\00\00\00{id:04}")
                (func (export "init") {init})
                (func (export "shutdown"))
                (func (export "on_request") {signature}
                    (drop (call $reply (i32.const 0) (i32.const 13)))))"#
            )
        };
        let original = guest(0, "", "(param i32)");
        let dispatch = runtime.start_http_guest(original.as_bytes()).await.unwrap();
        let mut active = 0;
        let mut sequence = 0;
        for (phase, count) in phases.into_iter().enumerate() {
            let started = std::time::Instant::now();
            for i in 0..count {
                sequence += 1;
                let id = match phase {
                    0 => 0,
                    4 => i % 2,
                    _ => sequence,
                };
                let candidate = match phase {
                    2 => guest(id, "", ""),
                    3 => guest(id, "unreachable", "(param i32)"),
                    _ => guest(id, "", "(param i32)"),
                };
                let result = runtime.reload_reactive_guest(candidate.as_bytes()).await;
                match phase {
                    2 => assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("export validation")
                    ),
                    3 => assert!(result.unwrap_err().to_string().contains("startup failed")),
                    _ => {
                        assert!(result.unwrap().is_none());
                        active = id;
                    }
                }
                assert!(runtime.cached_module_count() <= crate::runtime::MODULE_CACHE_CAPACITY);
                let reply = dispatch
                    .admit(
                        "GET",
                        "/",
                        &[],
                        tokio::time::Instant::now() + STARTUP_TIMEOUT,
                    )
                    .unwrap()
                    .dispatch()
                    .await
                    .unwrap();
                assert_eq!(reply.response.body, format!("{active:04}").as_bytes());
            }
            eprintln!(
                "phase {phase}: {count} reloads in {:?}, {} cached modules",
                started.elapsed(),
                runtime.cached_module_count()
            );
        }
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reload_cache_eviction_preserves_active_http_guest() {
        exercise_reload_cache([2, 2, 17, 17, 2]).await;
    }

    #[tokio::test]
    #[ignore = "2,400 reloads with HTTP checks; run separately to sample resident memory"]
    async fn reload_cache_stress() {
        exercise_reload_cache([1000, 500, 200, 200, 500]).await;
    }

    #[tokio::test]
    async fn reload_drains_active_request_without_replaying_queued_work() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::sync::Notify;

        let (_directory, mut runtime) = runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let (host_entered, host_release, host_counts) =
            (entered.clone(), release.clone(), counts.clone());
        Arc::get_mut(&mut runtime.executor)
            .unwrap()
            .linker
            .func_wrap_async("test", "barrier", move |_, (generation,): (u32,)| {
                let (entered, release, counts) = (
                    host_entered.clone(),
                    host_release.clone(),
                    host_counts.clone(),
                );
                Box::new(async move {
                    counts[generation as usize].fetch_add(1, Ordering::Relaxed);
                    if generation == 0 {
                        entered.notify_one();
                        release.notified().await;
                    }
                })
            })
            .unwrap();
        let guest = |generation| {
            format!(
                r#"(module
            (import "test" "barrier" (func $barrier (param i32)))
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "\01\c8\00\00\00\00\00\00\00")
            (func (export "init")) (func (export "shutdown"))
            (func (export "on_request") (param i32)
                (call $barrier (i32.const {generation}))
                (drop (call $reply (i32.const 0) (i32.const 9)))))"#
            )
        };
        let new = guest(1);
        runtime.executor.compile(new.as_bytes()).unwrap();
        let dispatch = runtime.start_http_guest(guest(0).as_bytes()).await.unwrap();
        let admit = || {
            dispatch.admit(
                "GET",
                "/",
                &[],
                tokio::time::Instant::now() + STARTUP_TIMEOUT,
            )
        };
        let active = tokio::spawn(admit().unwrap().dispatch());
        timeout(STARTUP_TIMEOUT, entered.notified()).await.unwrap();
        let mut queued = Box::pin(admit().unwrap().dispatch());
        assert!(
            queued
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        let (reloaded, ()) = tokio::join!(runtime.reload_reactive_guest(new.as_bytes()), async {
            timeout(CALLBACK_TIMEOUT, async {
                while admit().is_ok() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            release.notify_one();
        });
        assert!(reloaded.unwrap().is_none());
        assert_eq!(active.await.unwrap().unwrap().response.status, 200);
        assert!(matches!(queued.await, Err(503)));
        assert_eq!(
            admit().unwrap().dispatch().await.unwrap().response.status,
            200
        );
        assert_eq!(
            counts.each_ref().map(|count| count.load(Ordering::Relaxed)),
            [1, 1]
        );
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reload_preserves_confirmed_crdt_write_from_failed_init() {
        let directory = tempfile::tempdir().unwrap();
        let config = || RuntimeConfig {
            datastore_path: directory.path().into(),
            sync: Some(crate::sync_config::SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        };
        let mut runtime = Runtime::new(config()).unwrap();
        runtime.start_sync().await.unwrap();
        runtime.start_reactive_guest(STATEFUL).await.unwrap();
        let candidate = br#"(module
            (import "nx" "crdt_gcounter_inc" (func $inc (param i32 i32 i64) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "reload")
            (func (export "init")
                (if (call $inc (i32.const 0) (i32.const 6) (i64.const 1)) (then unreachable))
                unreachable)
            (func (export "shutdown") unreachable))"#;
        let error = runtime.reload_reactive_guest(candidate).await.unwrap_err();
        assert!(error.to_string().contains("not rolled back"));
        assert_eq!(runtime.get_counter_value("reload").await, Some(1));
        runtime.shutdown().await.unwrap();
        assert_eq!(runtime.store.get(b"done").unwrap(), Some(vec![1]));
        drop(runtime);
        let mut restarted = Runtime::new(config()).unwrap();
        restarted.start_sync().await.unwrap();
        assert_eq!(restarted.get_counter_value("reload").await, Some(1));
        restarted.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_events_progress_and_cancelled_jobs_do_not_execute() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "k")
            (data (i32.const 16) "\01\c8\00\00\00\02\00\00\00\00\00")
            (func (export "nx_remote_op_key") (result i64) i64.const 1)
            (func (export "init")) (func (export "shutdown"))
            (func (export "on_remote_op") (param i32)
                (i32.store8 (i32.const 25) (i32.add (i32.load8_u (i32.const 25)) (i32.const 1))))
            (func (export "on_request") (param i32)
                (i32.store8 (i32.const 26) (i32.add (i32.load8_u (i32.const 26)) (i32.const 1)))
                (drop (call $reply (i32.const 16) (i32.const 11)))))"#;
        let dispatch = runtime.start_http_guest(guest).await.unwrap();
        let events = runtime.reactive.as_ref().unwrap().events.clone();
        let subscription = events.current().unwrap();
        for _ in 0..3 {
            assert!(!subscription.enqueue(1));
        }
        let now = tokio::time::Instant::now();
        let admit = |deadline| dispatch.admit("GET", "/", &[], deadline);
        let mut queued = Vec::new();
        for index in 0..http::QUEUE {
            let request = admit(if index == 0 {
                now
            } else {
                now + STARTUP_TIMEOUT
            })
            .unwrap();
            let mut pending = Box::pin(request.dispatch());
            let result = pending
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
            if index >= 2 {
                assert!(result.is_pending());
                queued.push(pending);
            }
        }
        assert!(matches!(admit(now), Err(503)));
        for (index, pending) in queued.into_iter().enumerate() {
            let body = pending.await.unwrap().response.body;
            assert_eq!(body[1] as usize, index + 1);
            assert!(body[0] as usize >= (index + 1).min(3));
        }
        assert!(admit(now + STARTUP_TIMEOUT).is_ok());
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn non_http_guest_ignores_legacy_on_request_at_start_and_reload() {
        let (_directory, mut runtime) = runtime();
        let legacy = br#"(module (func (export "init")) (func (export "shutdown"))
            (func (export "on_request") (result i64) i64.const 42))"#;
        runtime.start_reactive_guest(legacy).await.unwrap();
        let warning = runtime.reload_reactive_guest(legacy).await.unwrap();
        assert!(warning.is_none());
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_invalid_export_fails_before_init() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module (memory (export "memory") 1) (func (export "init") unreachable)
            (func (export "shutdown")) (func (export "on_request")))"#;
        let error = runtime.start_http_guest(guest).await.err().unwrap();
        assert!(format!("{error:#}").contains("expected on_request"));
        assert!(runtime.reactive.is_none());
    }

    #[tokio::test]
    async fn http_submission_is_scoped_and_traps_discard_it() {
        for (body, expected) in [
            ("", 502),
            ("(drop (call $reply (i32.const -1) (i32.const 9)))", 502),
            ("call $ok call $ok", 502),
            ("call $ok unreachable", 500),
            ("call $ok (loop br 0)", 504),
        ] {
            let (_directory, mut runtime) = runtime();
            let guest = format!(
                r#"(module
                (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
                (memory (export "memory") 1) (data (i32.const 0) "\01\c8\00\00\00\00\00\00\00")
                (func $ok (drop (call $reply (i32.const 0) (i32.const 9))))
                (func (export "init") (if (i32.ne (call $reply (i32.const 0) (i32.const 9)) (i32.const -3)) (then unreachable)))
                (func (export "shutdown")) (func (export "on_request") (param i32) {body}))"#
            );
            let dispatch = runtime.start_http_guest(guest.as_bytes()).await.unwrap();
            let admit = || {
                dispatch
                    .admit(
                        "GET",
                        "/",
                        &[],
                        tokio::time::Instant::now() + STARTUP_TIMEOUT,
                    )
                    .unwrap()
                    .dispatch()
            };
            let (first, second) = tokio::join!(admit(), admit());
            assert_eq!(first.err(), Some(expected));
            assert_eq!(second.err(), Some(if expected == 502 { 502 } else { 503 }));
            runtime
                .run_module(br#"(module (func (export "run")))"#)
                .await
                .unwrap();
            assert_eq!(runtime.shutdown().await.is_err(), expected != 502);
        }
    }

    #[tokio::test]
    async fn failed_remote_callback_unsubscribes_without_stopping_the_runtime() {
        for (body, cause) in [("unreachable", "failed"), ("(loop br 0)", "timed out")] {
            let (_directory, mut runtime) = runtime();
            let guest = format!(
                r#"(module
                (memory (export "memory") 1) (data (i32.const 0) "k")
                (func (export "nx_remote_op_key") (result i64) i64.const 1)
                (func (export "init")) (func (export "shutdown") unreachable)
                (func (export "on_remote_op") (param i32) {body}))"#
            );
            runtime
                .start_reactive(guest.as_bytes(), STARTUP_TIMEOUT)
                .await
                .unwrap();
            let events = runtime.reactive.as_ref().unwrap().events.clone();
            assert!(!events.current().unwrap().enqueue(1));
            timeout(STARTUP_TIMEOUT, async {
                while events.current().is_some() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            runtime
                .run_module(br#"(module (func (export "run")))"#)
                .await
                .unwrap();
            let error = runtime.shutdown().await.unwrap_err();
            assert!(
                error.to_string().contains(&format!("on_remote_op {cause}")),
                "{error:#}"
            );
        }
    }

    #[tokio::test]
    async fn malformed_event_registrations_fail_before_init() {
        let (_directory, mut runtime) = runtime();
        for (exports, expected) in [
            (
                "(func (export \"on_tick\") (param i64))",
                "nx_tick_period_ms",
            ),
            (
                "(func (export \"on_tick\") (param i64)) (func (export \"nx_tick_period_ms\") (result i32) i32.const 0)",
                "tick period",
            ),
            ("(func (export \"on_peer_connected\"))", "on_peer_connected"),
            (
                "(func (export \"on_message\") (param i32))",
                "requires nx_message_topic",
            ),
            (
                "(func (export \"on_message\") (param i32)) (func (export \"nx_message_topic\") (result i64) i64.const 281474976710657)",
                "outside guest memory",
            ),
        ] {
            let guest = format!(
                "(module (memory (export \"memory\") 1) (func (export \"init\") unreachable) (func (export \"shutdown\")) {exports})"
            );
            let error = runtime
                .start_reactive(guest.as_bytes(), STARTUP_TIMEOUT)
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert!(runtime.reactive.is_none());
        }
    }

    #[tokio::test]
    async fn message_bytes_available_only_in_callback_and_only_in_bounds() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "event_read" (func $read (param i32 i32) (result i32)))
            (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "topic")
            (func $outside (if (i32.ne (call $read (i32.const 8) (i32.const 2)) (i32.const -3)) (then unreachable)))
            (func (export "init") call $outside) (func (export "shutdown") call $outside)
            (func (export "nx_message_topic") (result i64) i64.const 5)
            (func (export "on_message") (param $len i32)
                (if (i32.ne (call $read (i32.const 8) (i32.const 1)) (i32.const -2)) (then unreachable))
                (if (i32.ne (call $read (i32.const -1) (local.get $len)) (i32.const -3)) (then unreachable))
                (if (i32.ne (call $read (i32.const 8) (local.get $len)) (i32.const 2)) (then unreachable))
                (drop (call $set (i32.const 0) (i32.const 5) (i32.const 8) (local.get $len)))))"#;
        runtime
            .start_reactive(guest, STARTUP_TIMEOUT)
            .await
            .unwrap();
        let module = runtime.reactive.take().unwrap();
        assert!(!module.events.message("topic", vec![0, 255]));
        timeout(STARTUP_TIMEOUT, async {
            while runtime.store.get(b"topic").unwrap().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        module.stop(STARTUP_TIMEOUT).await.unwrap();
        assert_eq!(
            runtime.store.get(b"topic").unwrap().unwrap().as_slice(),
            &[0, 255]
        );
    }

    #[tokio::test]
    async fn invalid_remote_subscription_is_rejected_before_init() {
        for (descriptor, reason) in [
            (8193_u64, "exceeds"),
            (65536_u64 << 32 | 1, "outside"),
            (5, "reserved"),
        ] {
            let (_directory, mut runtime) = runtime();
            let guest = format!(
                r#"(module
                (memory (export "memory") 1) (data (i32.const 0) "__nx/")
                (func (export "nx_remote_op_key") (result i64) i64.const {descriptor})
                (func (export "on_remote_op") (param i32))
                (func (export "init") unreachable) (func (export "shutdown")))"#
            );
            let error = runtime
                .start_reactive(guest.as_bytes(), STARTUP_TIMEOUT)
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(reason));
            assert!(runtime.reactive.is_none());
        }
    }

    #[tokio::test]
    async fn shutdown_uses_initialized_instance_before_final_flush() {
        let (_directory, mut runtime) = runtime();
        runtime
            .start_reactive(STATEFUL, STARTUP_TIMEOUT)
            .await
            .unwrap();
        assert!(
            runtime
                .start_reactive(STATEFUL, STARTUP_TIMEOUT)
                .await
                .unwrap_err()
                .to_string()
                .contains("already active")
        );
        assert_eq!(runtime.store.get(b"done").unwrap(), None);
        let store = runtime.store.clone();
        let (reached, flushing) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        store.pause_next_flush(reached, paused);
        let observer = std::thread::spawn(move || {
            flushing.recv_timeout(STARTUP_TIMEOUT).unwrap();
            let value = store.get(b"done").unwrap();
            resume.send(()).unwrap();
            value
        });
        runtime.shutdown().await.unwrap();
        assert_eq!(observer.join().unwrap(), Some(vec![1]));
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn closed_event_receiver_still_waits_for_graceful_stop() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "done")
            (func (export "on_peer_connected") (param i32))
            (func (export "init")) (func (export "shutdown")
              (drop (call $set (i32.const 0) (i32.const 4) (i32.const 0) (i32.const 4)))))"#;
        runtime
            .start_reactive(guest, STARTUP_TIMEOUT)
            .await
            .unwrap();
        let module = runtime.reactive.as_mut().unwrap();
        module.events.close();
        assert!(
            timeout(Duration::from_millis(20), &mut module.worker)
                .await
                .is_err()
        );
        assert!(runtime.store.get(b"done").unwrap().is_none());
        runtime.shutdown().await.unwrap();
        assert_eq!(runtime.store.get(b"done").unwrap(), Some(b"done".to_vec()));
    }

    #[tokio::test]
    async fn blocked_guest_writer_does_not_consume_final_flush_budget() {
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = Runtime::new(RuntimeConfig {
            datastore_path: directory.path().into(),
            sync: Some(crate::sync_config::SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        })
        .unwrap();
        runtime.start_sync().await.unwrap();
        let id = nx_sync::NodeId::new("writer-test-peer");
        let peer = nx_net::Node::new(nx_net::NodeConfig::new(id.clone(), "127.0.0.1:0"));
        let address = peer.start_listener().await.unwrap();
        let (node, sender) = runtime.sync_handle().unwrap().guest_transport_for_test();
        node.connect_to_peer(&address.to_string()).await.unwrap();
        let frame = node
            .prepare_guest_message(&id, "topic".into(), vec![1])
            .await
            .unwrap();
        let writer = frame.hold_writer_for_test().await;
        let generation = frame.generation();
        sender.try_send(frame).ok().unwrap();
        timeout(STARTUP_TIMEOUT, async {
            while sender.capacity() < sender.max_capacity() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!generation.is_closed());
        let before = runtime.store.completed_flushes();
        runtime
            .shutdown_with_timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert!(generation.is_closed());
        assert!(runtime.store.completed_flushes() > before);
        drop(writer);
        peer.shutdown().await;
    }

    #[tokio::test]
    async fn stalled_compiler_does_not_block_reactive_startup_deadline() {
        let (_directory, mut runtime) = runtime();
        let executor = runtime.executor.clone();
        let (locked, ready) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _cache = executor.module_cache.lock().unwrap();
            locked.send(()).unwrap();
            wait.recv_timeout(STARTUP_TIMEOUT)
                .expect("startup deadline did not interrupt cache wait");
        });
        ready.await.unwrap();
        let error = runtime
            .start_reactive(STATEFUL, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("initialization timed out"));
        assert!(runtime.reactive.is_none());
        release.send(()).unwrap();
        holder.join().unwrap();
        runtime
            .start_reactive(STATEFUL, STARTUP_TIMEOUT)
            .await
            .unwrap();
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn invalid_exports_and_traps_do_not_claim_the_instance() {
        let (_directory, mut runtime) = runtime();
        for (guest, cause) in [
            ("(module (func (export \"run\")))", "expected init"),
            (
                "(module (func (export \"init\") unreachable) (func (export \"shutdown\") (param i32)))",
                "expected shutdown",
            ),
            (
                "(module (func (export \"init\") unreachable) (func (export \"shutdown\")))",
                "init failed",
            ),
        ] {
            let error = runtime
                .start_reactive(guest.as_bytes(), STARTUP_TIMEOUT)
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(cause));
            assert!(runtime.reactive.is_none());
        }
        runtime
            .start_reactive(STATEFUL, STARTUP_TIMEOUT)
            .await
            .unwrap();
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn stop_during_init_does_not_run_shutdown() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "db_set" (func $set (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1) (data (i32.const 0) "init")
            (func (export "init") (drop (call $set (i32.const 0) (i32.const 4) (i32.const 0) (i32.const 4))) (loop br 0))
            (func (export "shutdown") unreachable))"#;
        let store = runtime.store.clone();
        let signal = async {
            while store.get(b"init").unwrap().is_none() {
                tokio::task::yield_now().await;
            }
            ShutdownSignal::Interrupt
        };
        runtime.run_reactive_until(guest, signal).await.unwrap();
        assert!(runtime.reactive.is_none());
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn looping_init_is_bounded_and_one_shot_still_runs() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module (func (export "init") (loop br 0)) (func (export "shutdown") unreachable) (func (export "_start")))"#;
        let error = runtime
            .start_reactive(guest, Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("initialization timed out"));
        runtime.run_module(guest).await.unwrap();
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_failure_does_not_skip_flush() {
        for (body, cause) in [
            ("unreachable", "shutdown failed"),
            ("(loop br 0)", "shutdown timed out"),
        ] {
            let (_directory, mut runtime) = runtime();
            let guest =
                format!("(module (func (export \"init\")) (func (export \"shutdown\") {body}))");
            runtime
                .start_reactive(guest.as_bytes(), STARTUP_TIMEOUT)
                .await
                .unwrap();
            let before = runtime.store.completed_flushes();
            let error = runtime
                .shutdown_with_timeout(Duration::from_secs(1))
                .await
                .unwrap_err();
            assert!(error.to_string().contains(cause), "{error:#}");
            assert_eq!(runtime.store.completed_flushes(), before + 1);
            runtime.shutdown().await.unwrap();
        }
    }
}
