use super::{Runtime, ShutdownSignal, wait_for_shutdown_signal};
use anyhow::{Context, Result, ensure};
use std::{future::Future, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct ReactiveModule {
    stop: Option<oneshot::Sender<()>>,
    worker: JoinHandle<Result<()>>,
    module_id: String,
}

impl ReactiveModule {
    pub(super) async fn stop(mut self, budget: Duration) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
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
        self.worker.abort();
    }
}

impl Runtime {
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
        ensure!(self.reactive.is_none(), "reactive module already active");
        let module_id = self.config.module_id.clone();
        let startup = async {
            let (mut store, instance, _) = self.executor.instantiate(bytes, &module_id).await?;
            let init = instance
                .get_typed_func::<(), ()>(&mut store, "init")
                .map_err(|error| anyhow::anyhow!("expected init: () -> (): {error}"))?;
            let shutdown = instance
                .get_typed_func::<(), ()>(&mut store, "shutdown")
                .map_err(|error| anyhow::anyhow!("expected shutdown: () -> (): {error}"))?;
            init.call_async(&mut store, ())
                .await
                .map_err(|error| anyhow::anyhow!("init failed: {error}"))?;
            Ok::<_, anyhow::Error>((store, shutdown))
        };
        let (mut store, shutdown) = timeout(budget, startup)
            .await
            .with_context(|| format!("module {module_id}: initialization timed out"))?
            .with_context(|| format!("module {module_id}: reactive startup failed"))?;
        let (stop, stopped) = oneshot::channel();
        let guest_id = module_id.clone();
        let worker = tokio::spawn(async move {
            if stopped.await.is_ok() {
                shutdown.call_async(&mut store, ()).await.map_err(|error| {
                    anyhow::anyhow!("module {guest_id}: shutdown failed: {error}")
                })?;
            }
            Ok(())
        });
        tracing::info!(%module_id, "reactive module ready");
        self.reactive = Some(ReactiveModule {
            stop: Some(stop),
            worker,
            module_id,
        });
        Ok(())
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
