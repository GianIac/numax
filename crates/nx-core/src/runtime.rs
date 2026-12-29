use anyhow::{Result, anyhow};
use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::time::Instant;
use wasmtime::{Engine, Linker, Module, Store, StoreLimitsBuilder};
use wasmtime_wasi::{WasiCtx, p1};

use nx_store::Store as NxStore;
use nx_sync::NodeId;

use crate::control::{ModuleRegistry, RuntimeControlHandle};
use crate::host_api;
use crate::observability::{
    ObservabilityConfig, ObservabilityServer, RuntimeMetrics, start_server,
};
use crate::sync_config::SyncConfig;
use crate::sync_manager::{SyncHandle, SyncManager};

pub mod http;
mod lifecycle;

pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const NODE_ID_STORE_KEY: &[u8] = b"__nx/runtime/node_id";
const WASM_EPOCH_INTERVAL: Duration = Duration::from_millis(10);
const MODULE_CACHE_CAPACITY: usize = 16;
const MODULE_CACHE_IMAGE_BYTES: usize = 64 << 20;

#[derive(Default)]
struct ModuleCache {
    // Least recently used first. With at most 16 entries a scan avoids a second index.
    entries: VecDeque<([u8; 32], Module)>,
    image_bytes: usize,
}

impl ModuleCache {
    fn image_size(module: &Module) -> usize {
        let image = module.image_range();
        image.end.addr() - image.start.addr()
    }

    fn get(&mut self, key: &[u8; 32]) -> Option<Module> {
        let index = self.entries.iter().position(|(hash, _)| hash == key)?;
        let entry = self.entries.remove(index)?;
        let module = entry.1.clone();
        self.entries.push_back(entry);
        Some(module)
    }

    fn insert(&mut self, key: [u8; 32], module: &Module, budget: usize) -> Vec<Module> {
        let mut evicted = Vec::new();
        let size = Self::image_size(module);
        if size > budget {
            return evicted;
        }
        while self.entries.len() >= MODULE_CACHE_CAPACITY || self.image_bytes > budget - size {
            let (_, oldest) = self.entries.pop_front().expect("cache accounting mismatch");
            self.image_bytes -= Self::image_size(&oldest);
            evicted.push(oldest);
        }
        self.entries.push_back((key, module.clone()));
        self.image_bytes += size;
        evicted
    }
}

/// Advance epochs independently of Tokio: a guest may occupy its only worker.
struct EpochTicker {
    stop: Option<mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl EpochTicker {
    fn start(engine: Engine) -> Result<Self> {
        let (stop, receiver) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("nx-wasm-epochs".to_string())
            .spawn(move || {
                while matches!(
                    receiver.recv_timeout(WASM_EPOCH_INTERVAL),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    engine.increment_epoch();
                }
            })?;
        Ok(Self {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for EpochTicker {
    fn drop(&mut self) {
        // Disconnecting wakes the ticker immediately, including on startup rollback.
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownSignal {
    Interrupt,
    Terminate,
    Hangup,
}

// Runtime config
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// enable or not wasi support
    pub enable_wasi: bool,

    /// Maximum linear memory a module may allocate, in bytes.
    /// Enforced per-invocation via wasmtime StoreLimits.
    pub max_memory_bytes: Option<u64>,

    /// The path to the datastore.
    pub datastore_path: PathBuf,

    /// config sync (None = sync disabled).
    pub sync: Option<SyncConfig>,

    /// Observability HTTP endpoint (None = disabled).
    pub observability: Option<ObservabilityConfig>,

    /// Identifier exposed to the guest module through the System host API.
    pub module_id: String,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            enable_wasi: true,
            max_memory_bytes: None,
            datastore_path: PathBuf::from("./nx-data"),
            sync: None,
            observability: None,
            module_id: "unknown".to_string(),
        }
    }
}

/// Host status associated with the Store.
pub struct HostState {
    pub(crate) kv_slot: Arc<tokio::sync::Semaphore>,
    pub(crate) http_response: http::Submission,
    pub(crate) callback_bytes: Option<Vec<u8>>,
    pub wasi: Option<p1::WasiP1Ctx>,
    pub store: Arc<NxStore>,
    pub sync_handle: Option<SyncHandle>,
    pub module_id: Arc<str>,
    /// Per-invocation resource limits (memory cap, instance/table counts).
    pub limits: wasmtime::StoreLimits,
}

pub(crate) struct RuntimeExecutor {
    kv_slot: Arc<tokio::sync::Semaphore>,
    engine: Engine,
    _epoch_ticker: EpochTicker,
    linker: Linker<HostState>,
    enable_wasi: bool,
    max_memory_bytes: Option<u64>,
    store: Arc<NxStore>,
    metrics: Arc<RuntimeMetrics>,
    sync_handle: Option<SyncHandle>,
    module_cache: Mutex<ModuleCache>,
}

pub struct Runtime {
    executor: Arc<RuntimeExecutor>,
    config: RuntimeConfig,
    store: Arc<NxStore>,
    metrics: Arc<RuntimeMetrics>,
    module_registry: ModuleRegistry,

    sync_manager: Option<SyncManager>,
    sync_handle: Option<SyncHandle>,
    observability_server: Option<ObservabilityServer>,
    final_flush: Option<tokio::task::JoinHandle<Result<()>>>,
    reactive: Option<lifecycle::ReactiveModule>,
}

impl Runtime {
    pub fn new(config: RuntimeConfig) -> Result<Self> {
        let mut discovery = crate::RuntimeDiscoveryConfig::default();
        if let Some(sync) = &config.sync {
            discovery.max_candidates = discovery.max_candidates.max(sync.peers.len());
        }
        Self::new_with_discovery(config, discovery)
    }

    /// Create a runtime with an explicitly resolved peer discovery policy.
    pub fn new_with_discovery(
        config: RuntimeConfig,
        discovery: crate::RuntimeDiscoveryConfig,
    ) -> Result<Self> {
        // Engine: async support is required so wasmtime can yield across host calls
        let mut wasm_cfg = wasmtime::Config::new();
        wasm_cfg.wasm_backtrace_details(wasmtime::WasmBacktraceDetails::Enable);
        wasm_cfg.epoch_interruption(true);

        let engine = Engine::new(&wasm_cfg)?;
        let mut linker: Linker<HostState> = Linker::new(&engine);

        // host_log (namespace "nx", func "host_log")
        host_api::log::add_to_linker(&mut linker)?;

        // host_db (namespace "nx", func "db_get", "db_set" etc.)
        host_api::db::add_to_linker(&mut linker)?;

        // host_time (namespace "nx", func "time_now", "time_monotonic")
        host_api::time::add_to_linker(&mut linker)?;

        // host_crypto (namespace "nx", func "random_bytes", "hash_sha256", "hash_blake3")
        host_api::crypto::add_to_linker(&mut linker)?;

        // host_system (namespace "nx", func "env_get", "module_id", "abort")
        host_api::system::add_to_linker(&mut linker)?;

        // host_net (namespace "nx", func "net_node_id", "net_peers")
        host_api::net::add_to_linker(&mut linker)?;
        http::register(&mut linker)?;

        // host_crdt (namespace "nx", func "crdt_gcounter_inc", "crdt_gcounter_value")
        host_api::crdt::add_to_linker(&mut linker)?;

        // WASI base (preview1 / p1) — async variant, required by async engine.
        if config.enable_wasi {
            wasmtime_wasi::p1::add_to_linker_async(&mut linker, |state: &mut HostState| {
                state
                    .wasi
                    .as_mut()
                    .expect("WASI enabled but not initialized in the store")
            })?;
        }

        // open the datastore ONE TIME HERE
        let store = NxStore::open(&config.datastore_path)
            .map_err(|e| anyhow!("Failed to open datastore: {e}"))?;
        let store = Arc::new(store);
        let metrics = Arc::new(RuntimeMetrics::default());
        metrics.set_ready(config.sync.is_none());

        // Initialize SyncManager if configured, and derive its handle up-front so every HostState built afterwards sees the same op channel.
        let (sync_manager, sync_handle) = if let Some(ref sync_config) = config.sync {
            let node_id = load_or_create_node_id(&store)?;
            let (providers, discovery_runtime) =
                crate::discovery::build_runtime_discovery(&node_id, sync_config, &discovery)?;
            let manager = SyncManager::try_new_with_discovery(
                node_id,
                sync_config.clone(),
                Arc::clone(&store),
                Arc::clone(&metrics),
                providers,
                discovery_runtime,
            )?;
            let handle = manager.handle();
            (Some(manager), Some(handle))
        } else {
            (None, None)
        };

        let executor = Arc::new(RuntimeExecutor {
            kv_slot: Arc::new(tokio::sync::Semaphore::new(1)),
            _epoch_ticker: EpochTicker::start(engine.clone())?,
            engine,
            linker,
            enable_wasi: config.enable_wasi,
            max_memory_bytes: config.max_memory_bytes,
            store: Arc::clone(&store),
            metrics: Arc::clone(&metrics),
            sync_handle: sync_handle.clone(),
            module_cache: Mutex::new(ModuleCache::default()),
        });
        let module_registry = ModuleRegistry::new(Arc::clone(&store));

        Ok(Self {
            executor,
            config,
            store,
            metrics,
            module_registry,
            sync_manager,
            sync_handle,
            observability_server: None,
            final_flush: None,
            reactive: None,
        })
    }

    /// Start the optional observability HTTP endpoint.
    pub async fn start_observability(&mut self) -> Result<Option<std::net::SocketAddr>> {
        let Some(config) = self.config.observability.clone() else {
            return Ok(None);
        };
        if self.observability_server.is_some() {
            return Ok(None);
        }

        let (addr, server) =
            start_server(config, Arc::clone(&self.metrics), Arc::clone(&self.store)).await?;
        self.observability_server = Some(server);
        tracing::info!(addr = %addr, "observability endpoint started");
        Ok(Some(addr))
    }

    /// Start sync networking
    pub async fn start_sync(&mut self) -> Result<()> {
        let Some(manager) = self.sync_manager.as_mut() else {
            tracing::debug!("start_sync: no sync configured, skipping");
            return Ok(());
        };
        manager
            .start()
            .await
            .map_err(|e| anyhow!("sync manager failed to start: {e}"))?;
        self.metrics.set_ready(true);
        tracing::info!(
            node_id = %manager.node_id(),
            "sync manager started"
        );
        Ok(())
    }

    /// Stop sync background tasks and close network connections.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.shutdown_with_timeout(DEFAULT_SHUTDOWN_TIMEOUT).await
    }

    /// Stop background tasks and flush the local store, bounded by `timeout`.
    pub async fn shutdown_with_timeout(&mut self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, self.shutdown_inner(timeout / 2))
            .await
            .map_err(|_| anyhow!("shutdown timed out after {:?}", timeout))?
    }

    async fn shutdown_inner(&mut self, guest_budget: Duration) -> Result<()> {
        self.metrics.set_ready(false);

        let guest_result = match self.reactive.take() {
            Some(module) => module.stop(guest_budget).await,
            None => Ok(()),
        };

        if let Some(manager) = self.sync_manager.as_mut() {
            manager
                .shutdown()
                .await
                .map_err(|e| anyhow!("sync manager failed to shut down: {e}"))?;
        } else {
            tracing::debug!("shutdown: no sync configured, skipping sync manager");
        }

        // A cancelled guest can leave an already submitted KV operation in flight.
        // Close admission while holding its slot, before starting the final flush.
        let slot = &self.executor.kv_slot;
        if !slot.is_closed() {
            let _permit = slot.acquire().await?;
            slot.close();
        }
        let flush = self.final_flush.get_or_insert_with(|| {
            let store = Arc::clone(&self.store);
            tokio::task::spawn_blocking(move || {
                store.flush().map_err(|error| {
                    tracing::warn!(error = %error, "final datastore flush failed");
                    anyhow!("failed to flush datastore: {error}")
                })?;
                Ok(())
            })
        });
        let result = flush.await;
        self.final_flush = None;
        result.map_err(|error| anyhow!("final datastore flush task failed: {error}"))??;

        if let Some(server) = self.observability_server.take() {
            server.shutdown().await;
        }

        tracing::info!("runtime shutdown complete");
        guest_result
    }

    /// Return a clonable handle to the SyncManager (if present).
    pub fn sync_handle(&self) -> Option<SyncHandle> {
        self.sync_handle.clone()
    }

    /// Return true when this runtime owns an active sync manager.
    pub fn sync_enabled(&self) -> bool {
        self.sync_handle.is_some()
    }

    /// Return the shared control-plane handle used by in-process management adapters.
    pub fn control_handle(&self) -> RuntimeControlHandle {
        RuntimeControlHandle::new(
            Arc::clone(&self.executor),
            self.module_registry.clone(),
            Arc::clone(&self.store),
            Arc::clone(&self.metrics),
            self.sync_handle.clone(),
        )
    }

    /// Return the current value of a GCounter, if sync is enabled.
    pub async fn get_counter_value(&self, key: &str) -> Option<u64> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_counter_value(key).await)
    }

    /// Return the current value of a PNCounter, if sync is enabled.
    pub async fn get_pncounter_value(&self, key: &str) -> Option<i64> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_pncounter_value(key).await)
    }

    /// Return the current value of an LWW-Register, if sync is enabled.
    pub async fn get_lww_register_value(&self, key: &str) -> Option<Option<Vec<u8>>> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_lww_register_value(key).await)
    }

    /// Return the visible elements of an ORSet, if sync is enabled.
    pub async fn get_orset_elements(&self, key: &str) -> Option<Vec<String>> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_orset_elements(key).await)
    }

    /// Return the visible entries of an LWW-Map, if sync is enabled.
    pub async fn get_lww_map_entries(&self, key: &str) -> Option<Vec<(String, Vec<u8>)>> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_lww_map_entries(key).await)
    }

    /// Return the visible values of an RGA, if sync is enabled.
    pub async fn get_rga_values(&self, key: &str) -> Option<Vec<Vec<u8>>> {
        let manager = self.sync_manager.as_ref()?;
        Some(manager.get_rga_values(key).await)
    }

    /// Keep the runtime alive while sync background tasks do their work.
    pub async fn serve(&self) -> Result<()> {
        let _ = self
            .serve_until_shutdown(wait_for_shutdown_signal())
            .await?;
        Ok(())
    }

    /// Testable variant of `serve`: the caller provides the shutdown signal.
    pub async fn serve_until_shutdown<S>(&self, shutdown: S) -> Result<Option<ShutdownSignal>>
    where
        S: Future<Output = ShutdownSignal>,
    {
        if !self.sync_enabled() {
            tracing::debug!("serve: sync disabled, nothing to keep alive");
            return Ok(None);
        }

        Ok(Some(self.wait_until_shutdown_with(shutdown).await))
    }

    /// Keep the runtime alive until the process receives a shutdown signal.
    ///
    /// Unlike [`Self::serve`], this is independent from sync and is suitable
    /// for daemon processes that may expose other runtime services.
    pub async fn wait_until_shutdown(&self) -> ShutdownSignal {
        self.wait_until_shutdown_with(wait_for_shutdown_signal())
            .await
    }

    /// Testable variant of [`Self::wait_until_shutdown`].
    pub async fn wait_until_shutdown_with<S>(&self, shutdown: S) -> ShutdownSignal
    where
        S: Future<Output = ShutdownSignal>,
    {
        tracing::info!("runtime waiting for shutdown");
        let signal = shutdown.await;
        tracing::info!(?signal, "runtime shutdown requested");
        signal
    }

    /// Keep sync alive for a bounded settle window, then return.
    pub async fn settle_for(&self, duration: Duration) -> Result<()> {
        if !self.sync_enabled() {
            tracing::debug!("settle_for: sync disabled, nothing to settle");
            return Ok(());
        }

        tracing::info!(?duration, "runtime entering sync settle mode");
        tokio::time::sleep(duration).await;
        tracing::info!("runtime settle complete");

        Ok(())
    }

    /// Keep sync alive before the guest runs, retrying configured peers during the window.
    pub async fn wait_before_run(&self, duration: Duration) -> Result<()> {
        if !self.sync_enabled() {
            tracing::debug!("wait_before_run: sync disabled, nothing to wait for");
            return Ok(());
        }

        tracing::info!(?duration, "runtime waiting before guest run");
        let deadline = Instant::now() + duration;

        loop {
            if let Some(manager) = self.sync_manager.as_ref() {
                manager.reconnect_configured_peers().await;
            }

            let now = Instant::now();
            if now >= deadline {
                break;
            }

            let remaining = deadline - now;
            tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
        }

        Ok(())
    }

    pub async fn run_module(&self, wasm_bytes: &[u8]) -> Result<()> {
        self.executor
            .run_module(wasm_bytes, &self.config.module_id)
            .await
    }

    #[cfg(test)]
    fn cached_module_count(&self) -> usize {
        self.executor.cached_module_count()
    }
}

impl RuntimeExecutor {
    pub(crate) fn validate_module(&self, wasm_bytes: &[u8]) -> Result<()> {
        Module::validate(&self.engine, wasm_bytes)
            .map_err(|error| anyhow!("Invalid module (compile/validate): {error}"))
    }

    pub(crate) async fn run_module(&self, wasm_bytes: &[u8], module_id: &str) -> Result<()> {
        let compiled = self.compile(wasm_bytes)?;
        let (mut store, instance, module_key) = self.instantiate(compiled, module_id).await?;
        self.run_one_shot(&mut store, instance, &module_key).await
    }

    async fn instantiate(
        &self,
        compiled: (Module, String),
        module_id: &str,
    ) -> Result<(Store<HostState>, wasmtime::Instance, String)> {
        let (module, module_key) = compiled;

        // handle shared to the DB
        let store_db = Arc::clone(&self.store);
        let module_id: Arc<str> = Arc::from(module_id);

        // Build per-invocation resource limits. max_memory_bytes is cast to usize;
        // on 32-bit hosts values above 4 GiB would truncate silently, but numax targets 64-bit hostswhere usize == u64, so the cast is lossless.
        let mut limits_builder = StoreLimitsBuilder::new();
        if let Some(max_bytes) = self.max_memory_bytes {
            limits_builder = limits_builder.memory_size(max_bytes as usize);
        }
        let limits = limits_builder.build();

        // Builds the host state for this run
        let host_state = if self.enable_wasi {
            let wasi = WasiCtx::builder().inherit_stdio().inherit_args().build_p1();

            HostState {
                kv_slot: self.kv_slot.clone(),
                wasi: Some(wasi),
                callback_bytes: None,
                http_response: Default::default(),
                store: store_db,
                sync_handle: self.sync_handle.clone(),
                module_id,
                limits,
            }
        } else {
            HostState {
                kv_slot: self.kv_slot.clone(),
                wasi: None,
                callback_bytes: None,
                http_response: Default::default(),
                store: store_db,
                sync_handle: self.sync_handle.clone(),
                module_id,
                limits,
            }
        };

        let mut store = Store::new(&self.engine, host_state);
        // Apply before instantiation, whose start function can also loop forever.
        // Yielding makes dropping the invocation future actually cancel the guest.
        store.set_epoch_deadline(1);
        // Wasmtime's default yield immediately wakes the same task. A CPU-bound
        // guest can then delay Tokio's I/O and signal driver across many polls.
        // Use Tokio's cooperative yield so shutdown signals and timers get a turn.
        store.epoch_deadline_callback(|_| {
            Ok(wasmtime::UpdateDeadline::YieldCustom(
                1,
                Box::pin(tokio::task::yield_now()),
            ))
        });

        // Register the limiter so wasmtime enforces memory_size on every
        store.limiter(|state| &mut state.limits);

        // Instantiation
        tracing::debug!(module_id = %module_key, "instantiating guest module");
        let instantiation_started = Instant::now();
        let instance = match self.linker.instantiate_async(&mut store, &module).await {
            Ok(instance) => instance,
            Err(error) => {
                self.metrics
                    .record_wasm_instantiation(&module_key, instantiation_started.elapsed());
                self.metrics.record_wasm_invocation(&module_key, false);
                return Err(anyhow!("Link error while instantiating module: {error}"));
            }
        };
        self.metrics
            .record_wasm_instantiation(&module_key, instantiation_started.elapsed());

        Ok((store, instance, module_key))
    }

    async fn run_one_shot(
        &self,
        store: &mut Store<HostState>,
        instance: wasmtime::Instance,
        module_key: &str,
    ) -> Result<()> {
        // Entrypoint: run / _start
        let run = match instance
            .get_typed_func::<(), ()>(&mut *store, "run")
            .or_else(|_| instance.get_typed_func::<(), ()>(&mut *store, "_start"))
        {
            Ok(run) => run,
            Err(error) => {
                self.metrics.record_wasm_invocation(module_key, false);
                return Err(anyhow!(
                    "No entrypoint found (expected `run` or `_start`): {error}"
                ));
            }
        };

        // Execution
        let initial_memory_bytes = exported_linear_memory_bytes(&instance, store);
        let execution_started = Instant::now();
        let result = run.call_async(&mut *store, ()).await;
        let execution_duration = execution_started.elapsed();
        let final_memory_bytes = exported_linear_memory_bytes(&instance, store);
        self.metrics.record_wasm_execution(
            module_key,
            execution_duration,
            initial_memory_bytes,
            final_memory_bytes,
        );
        self.metrics
            .record_wasm_invocation(module_key, result.is_ok());

        result.map_err(|error| anyhow!("Error while executing module: {error}"))
    }

    fn compile(&self, wasm_bytes: &[u8]) -> Result<(Module, String)> {
        let hash = blake3::hash(wasm_bytes);
        let key = hash.to_hex().to_string();
        let started = Instant::now();
        let result = self.compile_or_get_cached_module(wasm_bytes, *hash.as_bytes());
        let hit = matches!(result, Ok((_, true)));
        self.metrics.record_wasm_cache_lookup(&key, hit);
        if !hit {
            self.metrics
                .record_wasm_compilation(&key, started.elapsed());
        }
        if result.is_err() {
            self.metrics.record_wasm_invocation(&key, false);
        }
        result.map(|(module, _)| (module, key))
    }

    fn compile_or_get_cached_module(
        &self,
        wasm_bytes: &[u8],
        cache_key: [u8; 32],
    ) -> Result<(Module, bool)> {
        if let Some(module) = self
            .module_cache
            .lock()
            .map_err(|_| anyhow!("module cache lock poisoned"))?
            .get(&cache_key)
        {
            return Ok((module, true));
        }

        let module = Module::new(&self.engine, wasm_bytes)
            .map_err(|e| anyhow!("Invalid module (compile/validate): {e}"))?;
        let mut cache = self
            .module_cache
            .lock()
            .map_err(|_| anyhow!("module cache lock poisoned"))?;
        // A parallel miss may have populated this key while compilation ran unlocked.
        if let Some(existing) = cache.get(&cache_key) {
            return Ok((existing, false));
        }
        let evicted = cache.insert(cache_key, &module, MODULE_CACHE_IMAGE_BYTES);
        drop(cache);
        drop(evicted);

        Ok((module, false))
    }

    #[cfg(test)]
    pub(crate) fn cached_module_count(&self) -> usize {
        self.module_cache.lock().unwrap().entries.len()
    }
}

fn exported_linear_memory_bytes(
    instance: &wasmtime::Instance,
    store: &mut Store<HostState>,
) -> u64 {
    instance
        .get_memory(&mut *store, "memory")
        .map(|memory| u64::try_from(memory.data_size(&*store)).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn load_or_create_node_id(store: &NxStore) -> Result<NodeId> {
    if let Some(bytes) = store.get(NODE_ID_STORE_KEY)? {
        let id = String::from_utf8(bytes)
            .map_err(|e| anyhow!("stored runtime node id is not valid UTF-8: {e}"))?;
        if id.is_empty() {
            return Err(anyhow!("stored runtime node id is empty"));
        }
        return Ok(NodeId::new(id));
    }

    let node_id = NodeId::generate();
    store.set(NODE_ID_STORE_KEY, node_id.as_str().as_bytes())?;
    store.flush()?;
    Ok(node_id)
}

#[cfg(unix)]
pub async fn wait_for_shutdown_signal() -> ShutdownSignal {
    use tokio::signal::unix::{SignalKind, signal};

    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(signal) => signal,
        Err(e) => {
            tracing::warn!(error = %e, "failed to listen for SIGINT; falling back to ctrl_c");
            let _ = tokio::signal::ctrl_c().await;
            return ShutdownSignal::Interrupt;
        }
    };
    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(e) => {
            tracing::warn!(error = %e, "failed to listen for SIGTERM; falling back to ctrl_c");
            let _ = tokio::signal::ctrl_c().await;
            return ShutdownSignal::Interrupt;
        }
    };
    let mut sighup = match signal(SignalKind::hangup()) {
        Ok(signal) => signal,
        Err(e) => {
            tracing::warn!(error = %e, "failed to listen for SIGHUP; falling back to ctrl_c");
            let _ = tokio::signal::ctrl_c().await;
            return ShutdownSignal::Interrupt;
        }
    };

    tracing::debug!("shutdown signal handlers installed");
    tokio::select! {
        _ = sigint.recv() => ShutdownSignal::Interrupt,
        _ = sigterm.recv() => ShutdownSignal::Terminate,
        _ = sighup.recv() => ShutdownSignal::Hangup,
    }
}

#[cfg(not(unix))]
pub async fn wait_for_shutdown_signal() -> ShutdownSignal {
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::warn!(error = %e, "failed to listen for Ctrl+C");
    }

    ShutdownSignal::Interrupt
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync_config::SyncConfig;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::oneshot;
    use tokio::time::Instant;
    use tokio::time::{Duration, timeout};

    fn temp_datastore_path(prefix: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let mut path = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        path.push(format!("{prefix}-{nanos}-{seq}"));
        path
    }

    fn minimal_run_module() -> Vec<u8> {
        vec![
            0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // header
            0x01, 0x04, 0x01, 0x60, 0x00, 0x00, // type: () -> ()
            0x03, 0x02, 0x01, 0x00, // function section
            0x07, 0x07, 0x01, 0x03, b'r', b'u', b'n', 0x00, 0x00, // export run
            0x0a, 0x04, 0x01, 0x02, 0x00, 0x0b, // body
        ]
    }

    fn memory_growing_module() -> &'static [u8] {
        br#"(module
            (memory (export "memory") 1)
            (func (export "run")
                (drop (memory.grow (i32.const 1)))))"#
    }

    fn trapping_module() -> &'static [u8] {
        br#"(module (func (export "run") unreachable))"#
    }

    fn rga_insert_guest(
        out_id_ptr: u32,
        out_id_cap: u32,
        expected_code: i32,
        save_id: bool,
        trap_after_call: bool,
    ) -> Vec<u8> {
        let save_id = if save_id {
            format!(
                "(drop (call $db_set (i32.const 64) (i32.const 6) (i32.const {out_id_ptr}) (local.get $result)))"
            )
        } else {
            String::new()
        };
        let trap = if trap_after_call { "unreachable" } else { "" };
        format!(
            r#"(module
                (import "nx" "crdt_rga_insert"
                    (func $insert (param i32 i32 i32 i32 i32 i32 i32 i32) (result i32)))
                (import "nx" "db_set"
                    (func $db_set (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "comments:doc-1")
                (data (i32.const 32) "first")
                (data (i32.const 64) "rga-id")
                (func (export "run") (local $result i32)
                    (local.set $result
                        (call $insert
                            (i32.const 0) (i32.const 14)
                            (i32.const 0) (i32.const 0)
                            (i32.const 32) (i32.const 5)
                            (i32.const {out_id_ptr}) (i32.const {out_id_cap})))
                    (if (i32.ne (local.get $result) (i32.const {expected_code}))
                        (then unreachable))
                    {save_id}
                    {trap}))"#
        )
        .into_bytes()
    }

    fn orset_remove_guest(element: &str, expected_code: i32) -> Vec<u8> {
        format!(
            r#"(module
                (import "nx" "crdt_orset_remove"
                    (func $remove (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "tags:item-1")
                (data (i32.const 32) "{element}")
                (func (export "run")
                    (if (i32.ne
                            (call $remove
                                (i32.const 0) (i32.const 11)
                                (i32.const 32) (i32.const {element_len}))
                            (i32.const {expected_code}))
                        (then unreachable))))"#,
            element_len = element.len()
        )
        .into_bytes()
    }

    fn orset_add_guest(expected_code: i32) -> Vec<u8> {
        format!(
            r#"(module
                (import "nx" "crdt_orset_add"
                    (func $add (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "tags:item-1")
                (data (i32.const 32) "blue")
                (func (export "run")
                    (if (i32.ne
                            (call $add
                                (i32.const 0) (i32.const 11)
                                (i32.const 32) (i32.const 4))
                            (i32.const {expected_code}))
                        (then unreachable))))"#
        )
        .into_bytes()
    }

    fn crdt_mutation_guest(case: &str, trap_after_call: bool) -> Vec<u8> {
        let (import, parameters, arguments) = match case {
            "gcounter_inc" => (
                "crdt_gcounter_inc",
                "i32 i32 i64",
                "(i32.const 0) (i32.const 10) (i64.const 1)",
            ),
            "pncounter_inc" => (
                "crdt_pncounter_inc",
                "i32 i32 i64",
                "(i32.const 0) (i32.const 10) (i64.const 1)",
            ),
            "pncounter_dec" => (
                "crdt_pncounter_dec",
                "i32 i32 i64",
                "(i32.const 0) (i32.const 10) (i64.const 1)",
            ),
            "lww_set" => (
                "crdt_lww_set",
                "i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 64) (i32.const 5)",
            ),
            "lww_map_set" => (
                "crdt_lww_map_set",
                "i32 i32 i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 32) (i32.const 4) (i32.const 64) (i32.const 5)",
            ),
            "lww_map_remove" => (
                "crdt_lww_map_remove",
                "i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 32) (i32.const 4)",
            ),
            "orset_add" => (
                "crdt_orset_add",
                "i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 32) (i32.const 4)",
            ),
            "orset_remove" => (
                "crdt_orset_remove",
                "i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 32) (i32.const 4)",
            ),
            "rga_insert" => (
                "crdt_rga_insert",
                "i32 i32 i32 i32 i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 0) (i32.const 0) (i32.const 64) (i32.const 5) (i32.const 128) (i32.const 64)",
            ),
            "rga_delete" => (
                "crdt_rga_delete",
                "i32 i32 i32 i32",
                "(i32.const 0) (i32.const 10) (i32.const 96) (i32.const 7)",
            ),
            _ => panic!("unknown CRDT mutation case: {case}"),
        };
        let trap = if trap_after_call { "unreachable" } else { "" };
        format!(
            r#"(module
                (import "nx" "{import}" (func $mutate (param {parameters}) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "guest:crdt")
                (data (i32.const 32) "blue")
                (data (i32.const 64) "first")
                (data (i32.const 96) "missing")
                (func (export "run") (local $result i32)
                    (local.set $result (call $mutate {arguments}))
                    (if (i32.lt_s (local.get $result) (i32.const 0))
                        (then unreachable))
                    {trap}))"#
        )
        .into_bytes()
    }

    fn replay_ids(runtime: &Runtime) -> std::collections::HashSet<Vec<u8>> {
        runtime
            .store
            .scan_prefix(b"__nx/crdt/op-log/")
            .unwrap()
            .into_iter()
            .map(|(key, _)| key.strip_prefix(b"__nx/crdt/op-log/").unwrap().to_vec())
            .collect()
    }

    #[tokio::test]
    async fn guest_trap_does_not_retry_crdt_mutations_and_explicit_calls_get_new_ids() {
        for case in [
            "gcounter_inc",
            "pncounter_inc",
            "pncounter_dec",
            "lww_set",
            "lww_map_set",
            "lww_map_remove",
            "orset_add",
            "orset_remove",
            "rga_insert",
            "rga_delete",
        ] {
            let runtime = Runtime::new(RuntimeConfig {
                datastore_path: temp_datastore_path("numax-crdt-guest-interrupted-response"),
                enable_wasi: false,
                sync: Some(
                    SyncConfig::new()
                        .with_listen_addr("127.0.0.1:0")
                        .with_queued_ops_limit(4),
                ),
                ..RuntimeConfig::default()
            })
            .unwrap();

            if case == "orset_remove" {
                runtime
                    .run_module(&crdt_mutation_guest("orset_add", false))
                    .await
                    .unwrap();
            }
            let before = replay_ids(&runtime);
            assert!(
                runtime
                    .run_module(&crdt_mutation_guest(case, true))
                    .await
                    .is_err(),
                "{case}: guest response should be interrupted"
            );
            let after_trap = replay_ids(&runtime);
            assert_eq!(after_trap.len(), before.len() + 1, "{case}: first call");
            let first_id = after_trap.difference(&before).next().unwrap().clone();

            if case == "orset_remove" {
                runtime
                    .run_module(&crdt_mutation_guest("orset_add", false))
                    .await
                    .unwrap();
            }
            let before_second_call = replay_ids(&runtime);
            runtime
                .run_module(&crdt_mutation_guest(case, false))
                .await
                .unwrap();
            let after_second_call = replay_ids(&runtime);
            assert_eq!(
                after_second_call.len(),
                before_second_call.len() + 1,
                "{case}: explicit second call"
            );
            let second_id = after_second_call
                .difference(&before_second_call)
                .next()
                .unwrap();
            assert_ne!(second_id, &first_id, "{case}: operation identity");
            assert_eq!(
                runtime
                    .store
                    .scan_prefix(b"__nx/crdt/seen-op/")
                    .unwrap()
                    .len(),
                after_second_call.len(),
                "{case}: seen metadata"
            );
        }
    }

    #[tokio::test]
    async fn orset_remove_noop_succeeds_when_broadcast_queue_is_full() {
        let runtime = Runtime::new(RuntimeConfig {
            datastore_path: temp_datastore_path("numax-orset-noop-full-queue-test"),
            enable_wasi: false,
            sync: Some(
                SyncConfig::new()
                    .with_listen_addr("127.0.0.1:0")
                    .with_queued_ops_limit(1),
            ),
            ..RuntimeConfig::default()
        })
        .unwrap();

        runtime
            .run_module(&rga_insert_guest(128, 36, 36, false, false))
            .await
            .unwrap();
        assert!(
            runtime
                .sync_handle
                .as_ref()
                .unwrap()
                .op_sender()
                .try_reserve()
                .is_err()
        );
        runtime
            .run_module(&orset_remove_guest("missing", 0))
            .await
            .unwrap();

        assert!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/state/orset/")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/op-log/")
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn orset_remove_with_observed_tags_does_not_persist_when_queue_is_full() {
        let datastore_path = temp_datastore_path("numax-orset-remove-full-queue-test");
        let config = RuntimeConfig {
            datastore_path: datastore_path.clone(),
            enable_wasi: false,
            sync: Some(
                SyncConfig::new()
                    .with_listen_addr("127.0.0.1:0")
                    .with_queued_ops_limit(1),
            ),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config.clone()).unwrap();
        runtime.run_module(&orset_add_guest(0)).await.unwrap();
        drop(runtime);

        let runtime = Runtime::new(config).unwrap();
        assert_eq!(
            runtime.get_orset_elements("tags:item-1").await,
            Some(vec!["blue".to_string()])
        );
        runtime
            .run_module(&rga_insert_guest(128, 36, 36, false, false))
            .await
            .unwrap();
        assert!(
            runtime
                .sync_handle
                .as_ref()
                .unwrap()
                .op_sender()
                .try_reserve()
                .is_err()
        );

        runtime
            .run_module(&orset_remove_guest("blue", -3))
            .await
            .unwrap();

        assert_eq!(
            runtime.get_orset_elements("tags:item-1").await,
            Some(vec!["blue".to_string()])
        );
        assert_eq!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/op-log/")
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn rga_insert_guest_rejects_output_buffers_before_acceptance() {
        let runtime = Runtime::new(RuntimeConfig {
            datastore_path: temp_datastore_path("numax-rga-output-preflight-test"),
            enable_wasi: false,
            sync: Some(
                SyncConfig::new()
                    .with_listen_addr("127.0.0.1:0")
                    .with_queued_ops_limit(1),
            ),
            ..RuntimeConfig::default()
        })
        .unwrap();

        runtime
            .run_module(&rga_insert_guest(128, 35, -2, false, false))
            .await
            .unwrap();
        runtime
            .run_module(&rga_insert_guest(65_520, 36, -3, false, false))
            .await
            .unwrap();
        assert_eq!(
            runtime.get_rga_values("comments:doc-1").await,
            Some(Vec::new())
        );
        assert!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/state/rga/")
                .unwrap()
                .is_empty()
        );
        assert!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/seen-op/")
                .unwrap()
                .is_empty()
        );
        assert!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/op-log/")
                .unwrap()
                .is_empty()
        );

        runtime
            .run_module(&rga_insert_guest(128, 36, 36, true, false))
            .await
            .unwrap();
        assert_eq!(
            runtime.get_rga_values("comments:doc-1").await,
            Some(vec![b"first".to_vec()])
        );
        let output_id = String::from_utf8(runtime.store.get(b"rga-id").unwrap().unwrap()).unwrap();
        let op_log = runtime.store.scan_prefix(b"__nx/crdt/op-log/").unwrap();
        assert_eq!(op_log.len(), 1);
        assert_eq!(
            op_log[0].0.strip_prefix(b"__nx/crdt/op-log/").unwrap(),
            output_id.as_bytes()
        );
        assert_eq!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/seen-op/")
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn rga_insert_survives_guest_trap_after_flush_and_enqueue() {
        let datastore_path = temp_datastore_path("numax-rga-uncertain-response-test");
        let config = RuntimeConfig {
            datastore_path: datastore_path.clone(),
            enable_wasi: false,
            sync: Some(
                SyncConfig::new()
                    .with_listen_addr("127.0.0.1:0")
                    .with_queued_ops_limit(1),
            ),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();

        assert!(
            runtime
                .run_module(&rga_insert_guest(128, 36, 36, false, true))
                .await
                .is_err()
        );
        assert_eq!(
            runtime.get_rga_values("comments:doc-1").await,
            Some(vec![b"first".to_vec()])
        );
        let op_log = runtime.store.scan_prefix(b"__nx/crdt/op-log/").unwrap();
        assert_eq!(op_log.len(), 1);
        let accepted_id = op_log[0]
            .0
            .strip_prefix(b"__nx/crdt/op-log/")
            .unwrap()
            .to_vec();
        assert_eq!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/seen-op/")
                .unwrap()
                .len(),
            1
        );

        // The unstarted manager keeps the first op in its one-slot broadcast queue.
        runtime
            .run_module(&rga_insert_guest(128, 36, -3, false, false))
            .await
            .unwrap();
        assert_eq!(
            runtime
                .store
                .scan_prefix(b"__nx/crdt/op-log/")
                .unwrap()
                .len(),
            1
        );
        drop(runtime);

        let reopened = Runtime::new(RuntimeConfig {
            datastore_path,
            enable_wasi: false,
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        })
        .unwrap();
        assert_eq!(
            reopened.get_rga_values("comments:doc-1").await,
            Some(vec![b"first".to_vec()])
        );
        let recovered_ops = reopened.store.scan_prefix(b"__nx/crdt/op-log/").unwrap();
        assert_eq!(recovered_ops.len(), 1);
        assert_eq!(
            recovered_ops[0]
                .0
                .strip_prefix(b"__nx/crdt/op-log/")
                .unwrap(),
            accepted_id
        );
    }

    #[tokio::test]
    async fn serve_returns_immediately_when_sync_is_disabled() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-nosync-test"),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let (_tx, rx) = oneshot::channel::<()>();

        runtime
            .serve_until_shutdown(async {
                let _ = rx.await;
                ShutdownSignal::Interrupt
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn serve_keeps_runtime_alive_until_shutdown() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-serve-test"),
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let (_tx, rx) = oneshot::channel::<()>();

        assert!(
            timeout(
                Duration::from_millis(25),
                runtime.serve_until_shutdown(async {
                    let _ = rx.await;
                    ShutdownSignal::Interrupt
                })
            )
            .await
            .is_err()
        );

        let (tx, rx) = oneshot::channel::<()>();
        tx.send(()).unwrap();
        let signal = timeout(
            Duration::from_secs(1),
            runtime.serve_until_shutdown(async {
                let _ = rx.await;
                ShutdownSignal::Terminate
            }),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(signal, Some(ShutdownSignal::Terminate));
    }

    #[tokio::test]
    async fn serve_returns_none_when_sync_is_disabled() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-nosync-signal-test"),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();

        let signal = runtime
            .serve_until_shutdown(async { ShutdownSignal::Hangup })
            .await
            .unwrap();

        assert_eq!(signal, None);
    }

    #[tokio::test]
    async fn wait_until_shutdown_keeps_runtime_alive_without_sync() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-daemon-nosync-test"),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let (_tx, rx) = oneshot::channel::<()>();

        assert!(
            timeout(
                Duration::from_millis(25),
                runtime.wait_until_shutdown_with(async {
                    let _ = rx.await;
                    ShutdownSignal::Interrupt
                })
            )
            .await
            .is_err()
        );

        let signal = runtime
            .wait_until_shutdown_with(async { ShutdownSignal::Terminate })
            .await;
        assert_eq!(signal, ShutdownSignal::Terminate);
    }

    #[tokio::test]
    async fn settle_returns_immediately_when_sync_is_disabled() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-settle-nosync-test"),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let started = Instant::now();

        runtime.settle_for(Duration::from_secs(5)).await.unwrap();

        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn settle_waits_for_requested_duration_when_sync_is_enabled() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-settle-test"),
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let duration = Duration::from_millis(25);
        let started = Instant::now();

        runtime.settle_for(duration).await.unwrap();

        assert!(started.elapsed() >= duration);
    }

    #[tokio::test]
    async fn shutdown_timeout_remains_responsive_during_final_flush() {
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = Runtime::new(RuntimeConfig {
            datastore_path: directory.path().to_path_buf(),
            ..RuntimeConfig::default()
        })
        .unwrap();
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let (progress_tx, progress_rx) = std::sync::mpsc::channel();
        let flushes_before = runtime.store.completed_flushes();
        runtime.store.pause_next_flush(reached_tx, resume_rx);
        let holder = std::thread::spawn(move || {
            reached_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let progressed = progress_rx.recv_timeout(Duration::from_millis(250)).is_ok();
            resume_tx.send(()).unwrap();
            progressed
        });
        let result = runtime
            .shutdown_with_timeout(Duration::from_millis(20))
            .await;
        let _ = progress_tx.send(());
        let progressed = holder.join().unwrap();
        runtime.shutdown().await.unwrap();
        assert_eq!(runtime.store.completed_flushes(), flushes_before + 1);
        assert!(progressed, "final flush blocked the async timeout");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("shutdown timed out")
        );
    }

    #[tokio::test]
    async fn shutdown_with_timeout_flushes_store_without_sync() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-shutdown-flush-test"),
            ..RuntimeConfig::default()
        };
        let mut runtime = Runtime::new(config).unwrap();

        runtime.store.set(b"key", b"value").unwrap();
        runtime
            .shutdown_with_timeout(Duration::from_secs(1))
            .await
            .unwrap();

        assert_eq!(runtime.store.get(b"key").unwrap(), Some(b"value".to_vec()));
    }

    #[test]
    fn module_cache_promotes_hits_and_respects_image_budget() {
        let engine = Engine::default();
        let module = Module::new(&engine, minimal_run_module()).unwrap();
        let size = ModuleCache::image_size(&module);
        let mut cache = ModuleCache::default();
        let budget = 2 * size;
        cache.insert([0; 32], &module, budget);
        cache.insert([1; 32], &module, budget);
        assert!(cache.get(&[0; 32]).is_some());
        cache.insert([2; 32], &module, budget);
        assert!(cache.get(&[1; 32]).is_none());
        assert!(cache.get(&[0; 32]).is_some());
        assert!(cache.get(&[2; 32]).is_some());
        assert_eq!(cache.image_bytes, budget);

        let oversized = Module::new(
            &engine,
            format!(r#"(module (data "{}"))"#, "a".repeat(budget)),
        )
        .unwrap();
        assert!(ModuleCache::image_size(&oversized) > budget);
        cache.insert([3; 32], &oversized, budget);
        assert!(cache.get(&[3; 32]).is_none());
        assert_eq!(cache.entries.len(), 2);
        assert_eq!(cache.image_bytes, budget);
    }

    #[tokio::test]
    async fn concurrent_compilations_share_one_cached_image() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(RuntimeConfig {
            datastore_path: directory.path().into(),
            ..Default::default()
        })
        .unwrap();
        let wasm = minimal_run_module();
        let start = std::sync::Barrier::new(4);
        let modules = std::thread::scope(|scope| {
            let threads = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        runtime.executor.compile(&wasm).unwrap().0
                    })
                })
                .collect::<Vec<_>>();
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert!(modules.iter().all(|m| Module::same(&modules[0], m)));
        let cache = runtime.executor.module_cache.lock().unwrap();
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.image_bytes, ModuleCache::image_size(&modules[0]));
    }

    #[tokio::test]
    async fn run_module_reuses_compiled_module_for_same_bytes() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-module-cache-test"),
            enable_wasi: false,
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let wasm = minimal_run_module();

        runtime.run_module(&wasm).await.unwrap();
        runtime.run_module(&wasm).await.unwrap();

        assert_eq!(runtime.cached_module_count(), 1);
        let module = blake3::hash(&wasm).to_hex().to_string();
        let rendered = runtime.metrics.render_for_test(&runtime.store);
        assert!(rendered.contains(&format!(
            "numax_wasm_module_cache_lookups_total{{module=\"{module}\",result=\"hit\"}} 1"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_module_cache_lookups_total{{module=\"{module}\",result=\"miss\"}} 1"
        )));
    }

    #[tokio::test]
    async fn run_module_records_execution_and_linear_memory_growth() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-module-metrics-test"),
            enable_wasi: false,
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let wasm = memory_growing_module();
        let module = blake3::hash(wasm).to_hex().to_string();

        runtime.run_module(wasm).await.unwrap();

        let rendered = runtime.metrics.render_for_test(&runtime.store);
        assert!(rendered.contains(&format!(
            "numax_wasm_invocations_total{{module=\"{module}\",status=\"ok\"}} 1"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_executions_total{{module=\"{module}\"}} 1"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_linear_memory_current_bytes{{module=\"{module}\"}} 131072"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_linear_memory_peak_bytes{{module=\"{module}\"}} 131072"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_linear_memory_growth_bytes_total{{module=\"{module}\"}} 65536"
        )));
    }

    #[tokio::test]
    async fn run_module_records_traps_as_failed_invocations() {
        let config = RuntimeConfig {
            datastore_path: temp_datastore_path("numax-runtime-module-error-metrics-test"),
            enable_wasi: false,
            ..RuntimeConfig::default()
        };
        let runtime = Runtime::new(config).unwrap();
        let wasm = trapping_module();
        let module = blake3::hash(wasm).to_hex().to_string();

        assert!(runtime.run_module(wasm).await.is_err());

        let rendered = runtime.metrics.render_for_test(&runtime.store);
        assert!(rendered.contains(&format!(
            "numax_wasm_invocations_total{{module=\"{module}\",status=\"error\"}} 1"
        )));
        assert!(rendered.contains(&format!(
            "numax_wasm_executions_total{{module=\"{module}\"}} 1"
        )));
    }

    #[tokio::test]
    async fn sync_runtime_reuses_persisted_node_id() {
        let datastore_path = temp_datastore_path("numax-runtime-node-id-test");
        let config = RuntimeConfig {
            datastore_path: datastore_path.clone(),
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        };

        let mut first = Runtime::new(config).unwrap();
        let first_node_id = first.sync_manager.as_ref().unwrap().node_id().clone();
        first.shutdown().await.unwrap();
        drop(first);

        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(datastore_path.join("db"))
            .unwrap();
        timeout(Duration::from_secs(5), async {
            let mut poll = tokio::time::interval(Duration::from_millis(5));
            loop {
                match file.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => {
                        poll.tick().await;
                    }
                    Err(error) => panic!("cannot observe datastore lock release: {error}"),
                }
            }
        })
        .await
        .expect("datastore lock was not released after runtime shutdown");
        drop(file);

        let second = Runtime::new(RuntimeConfig {
            datastore_path,
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        })
        .unwrap();

        assert_eq!(
            second.sync_manager.as_ref().unwrap().node_id(),
            &first_node_id
        );
    }

    #[test]
    fn sync_runtime_rejects_legacy_unversioned_data() {
        let datastore_path = temp_datastore_path("numax-runtime-legacy-schema-test");
        let store = NxStore::open(&datastore_path).unwrap();
        store
            .set(b"__nx/crdt/op-log/legacy-op", b"legacy-value")
            .unwrap();
        drop(store);

        let config = RuntimeConfig {
            datastore_path,
            sync: Some(SyncConfig::new().with_listen_addr("127.0.0.1:0")),
            ..RuntimeConfig::default()
        };

        let error = Runtime::new(config).err().expect("legacy schema must fail");
        assert!(
            error
                .to_string()
                .contains("legacy unversioned data found in op-log")
        );
    }
}
