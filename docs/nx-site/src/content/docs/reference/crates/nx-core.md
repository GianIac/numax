---
title: nx-core
description: Runtime, host APIs and sync orchestration.
---

`nx-core` is the center of the Numax stack. It owns WASM execution, the full host API surface,
the sync manager, and observability. `nx-cli` builds a `RuntimeConfig` and hands it to this crate.
Everything below that boundary lives here or in the crates it composes.

---

## Responsibilities

| Responsibility | Where |
|---|---|
| WASM module loading, compilation, caching | `runtime.rs` - `Runtime::run_module`, `compile_or_get_cached_module` |
| Shared runtime inspection and management operations | `control.rs` - `RuntimeIntrospection`, `RuntimeManagement`, `RuntimeControlHandle` |
| Persistent local module registry | `control.rs` - `ModuleRegistry` |
| Host API surface (all `nx` namespace imports) | `host_api/` - one file per API group |
| Lifecycle: start sync, run module, settle, serve, shutdown | `runtime.rs` - `Runtime` |
| Sync orchestration, in-memory CRDT registry and op-log | `sync_manager/manager.rs` - `SyncManager` |
| Remote operation application | `sync_manager/apply.rs` |
| Durable CRDT state and startup hydration | `sync_manager/storage.rs` |
| Anti-entropy, peer broadcast and reconnect handling | `sync_manager/replication.rs` + `nx-net` |
| Peer discovery contract and candidate coordination | `discovery.rs`, `sync_manager/candidates.rs` |
| Schema headers and offline migration support | `sync_manager/schema.rs`, `sync_manager/migration.rs` |
| Peer health tracking | `sync_manager/peer.rs` |
| NodeId persistence | `runtime.rs` - `load_or_create_node_id` |
| Observability HTTP endpoint | `observability.rs` - `ObservabilityServer` |
| Config types exposed to `nx-cli` | `sync_config.rs` - `SyncConfig`, re-exports `TlsConfig`, `ObservabilityConfig` |

---

## Runtime

The `Runtime` struct is the public API of `nx-core`. `nx-cli` builds one, calls methods on it
in order, then shuts it down.

```rust
pub struct Runtime {
    executor:             Arc<RuntimeExecutor>, // engine, linker and module cache
    config:               RuntimeConfig,
    store:                Arc<NxStore>,    // shared with every HostState and the sync manager
    metrics:              Arc<RuntimeMetrics>,
    module_registry:      ModuleRegistry,  // persistent local WASM artifacts
    sync_manager:         Option<SyncManager>,
    sync_handle:          Option<SyncHandle>, // cheap clone, passed to every HostState
    observability_server: Option<ObservabilityServer>,
}
```

### RuntimeConfig

```rust
pub struct RuntimeConfig {
    pub enable_wasi:       bool,           // default: true
    pub max_memory_bytes:  Option<u64>,    // per-invocation memory cap via StoreLimits
    pub datastore_path:    PathBuf,        // default: ./nx-data
    pub sync:              Option<SyncConfig>,
    pub observability:     Option<ObservabilityConfig>,
    pub module_id:         String,         // exposed to guest via system::module_id()
}
```

`sync: None` means no networking, no CRDT replication, no `SyncManager`.
The runtime still works - the store is local-only.

### HostState

One `HostState` is created per `run_module` invocation and attached to the wasmtime `Store`.

```rust
pub struct HostState {
    pub wasi:        Option<p1::WasiP1Ctx>,  // None when enable_wasi = false
    pub store:       Arc<NxStore>,           // same Arc as the Runtime
    pub sync_handle: Option<SyncHandle>,     // None when sync disabled
    pub module_id:   Arc<str>,
    pub limits:      wasmtime::StoreLimits,  // memory cap enforcement
}
```

### Lifecycle methods

Standard call order from `nx-cli`:

![Successful nx-cli run lifecycle, including optional settle and serve branches](/numax/diagrams/concepts/nx-core-run-lifecycle.svg)

[Mermaid source for this diagram](/numax/diagrams/concepts/nx-core-run-lifecycle.mmd)

This shows the successful `nx run` path, which constructs the runtime with
`new_with_discovery`. `start_observability()` and
`start_sync()` are called even when their features are disabled and then have
no effect. `settle_for(dur)` likewise returns immediately without sync. Without
`--settle-for`, `serve()` waits for a shutdown signal only when sync is enabled.
The CLI also shuts the runtime down if an earlier step fails.

| Method | What it does |
|---|---|
| `new(config)` | Opens sled store, builds wasmtime engine + linker with all host API functions registered, creates `SyncManager` if configured |
| `start_observability()` | Binds the HTTP metrics endpoint. No-op if not configured |
| `start_sync()` | Calls `SyncManager::start()`, starts TCP listener + dial loop. No-op if sync disabled |
| `wait_before_run(dur)` | Repeatedly reconnects current discovery candidates until the deadline. No-op if sync disabled |
| `run_module(bytes)` | Compiles or retrieves cached module, builds `HostState`, instantiates, calls `run()` or `_start()` |
| `control_handle()` | Returns the shared introspection and management handle used by transport adapters |
| `settle_for(dur)` | Sleeps for `dur`, keeping sync alive. No-op if sync disabled |
| `serve()` | Blocks until OS signal (SIGINT/SIGTERM/SIGHUP on Unix, Ctrl+C on Windows). No-op if sync disabled |
| `wait_until_shutdown()` | Blocks until an OS shutdown signal regardless of whether sync is enabled; used by daemon processes |
| `shutdown_with_timeout(dur)` | Stops sync manager, flushes sled store, shuts down observability server. Bounded by `dur` (default 30s) |

### Runtime peer control

| API | Result |
| --- | --- |
| `RuntimeManagement::add_peer(address)` | `PeerRegistration { address, created }` after manual-candidate persistence and publication. |
| `SyncHandle::add_peer(address)` | The same candidate-registration path for embedded callers. |
| `RuntimeIntrospection::inspect_peers(view, cursor, limit)` | `ControlPage<PeerObservation>` for candidates, connections, membership or recovery. |

`PeerView` selects the observation family. `PeerAcceptanceUncertain` indicates
that persistence may have completed without confirmation; retry the same
canonical endpoint after resolving the underlying failure. A successful
registration does not establish a remote identity or data readiness. See the
[management contract](/numax/guides/management-api/#add-a-persistent-peer-candidate).

### Module compilation cache

The runtime shares a BLAKE3-keyed least-recently-used cache across one-shot
execution, reactive startup and reload. It retains at most 16 modules and
64 MiB of compiled images, measured using Wasmtime's `Module::image_range()`.
Larger modules bypass the cache without evicting other entries. A candidate
that compiles but fails export validation or `init()` uses the same bounded
cache. Eviction releases only the cache's reference, not a running instance.

Compilation happens outside the cache lock. Concurrent misses may each incur
compilation cost and count as misses, but reuse the entry if another thread
inserted it in the meantime. Compilations in progress, active instances and
other runtime allocations are not covered by the image budget.

Registered Management API modules are separate persistent local artifacts. The
registry stores their bytes and metadata under the reserved `__nx/modules/`
namespace, derives stable IDs from the BLAKE3 digest, and restores them when the
runtime reopens the same datastore. Reserved entries are never exposed by
datastore introspection.

Collection methods on `RuntimeIntrospection` require `limit` between 1 and
`nx_core::control::MAX_CONTROL_PAGE_SIZE` (100), returning
`ControlError::InvalidLimit` outside that range. This validation also applies
to callers that use the Rust interface directly. Empty binary keys are valid,
and `Some(Vec::new())` is an exclusive cursor after the empty key.

The executor enables Wasmtime epoch interruption. A runtime-owned ticker
advances the engine epoch every 10 ms on a dedicated thread, independently of
Tokio workers. Guest code yields at epoch deadlines, including during WASM
instantiation, so cancellation can drop an in-flight execution. The ticker
stops when the last executor handle is dropped. Epochs do not interrupt
synchronous native host calls or compilation.

### NodeId persistence

On first start with sync enabled, `load_or_create_node_id` generates a `NodeId` and stores
it under `__nx/runtime/node_id` in sled. On subsequent starts it reads the same key.
This ensures a node always presents the same identity to its peers across restarts.

---

## SyncConfig

`SyncConfig` is the builder passed inside `RuntimeConfig` when sync is needed.
`nx-cli` builds it in `config.rs`; `nx-core` consumes it in `SyncManager::new`.

```rust
SyncConfig::new()
    .with_listen_addr("0.0.0.0:9000")
    .with_peer("127.0.0.1:9001")
    .with_tls(TlsConfig::new(cert, key, ca))
    .with_max_peers(16)
    .with_queued_ops_limit(5000)
    .with_op_log_limit(5000)
    .with_seen_ops_limit(50000)
    .with_max_message_size(8 * 1024 * 1024)
    .with_socket_timeout(Duration::from_secs(15))
    .with_reconnect_backoff(Duration::from_millis(250), Duration::from_secs(15))
    .with_peer_dead_after_failures(5)
    .with_anti_entropy_interval(Duration::from_secs(60))
    .with_serialization_format(SerializationFormat::Bincode)
```

**`is_enabled()`** returns `true` only when `listen_addr` is set.
Peers alone do not enable sync - a node must also listen.

### Defaults

| Field | Default |
|---|---|
| `max_peers` | 64 |
| `queued_ops_limit` | 10 000 |
| `op_log_limit` | 10 000 |
| `seen_ops_limit` | 100 000 |
| `max_message_size` | 16 MiB |
| `socket_timeout` | 30s |
| `reconnect_initial_delay` | 500ms |
| `reconnect_max_delay` | 30s |
| `peer_dead_after_failures` | 3 |
| `anti_entropy_interval` | 30s |
| `gossip_fanout_constant` / `gossip_max_fanout` | 3 / 64 |
| `gossip_rate.min_bytes_per_second` | 65,536 |
| `gossip_rate.max_bytes_per_second` | 4,194,304 |
| `gossip_rate.burst_bytes` | 256 KiB |
| `serialization_format` | `Bincode` |

---

## SyncManager

`SyncManager` owns the runtime side of replication. It is the bridge between host API calls
from guest modules and the network layer in `nx-net`.

The default constructor wraps configured peers in `StaticDiscovery` and remains
backward-compatible. Integrations can use `SyncManager::try_new_with_discovery`
with named `DiscoveryProvider` values and `DiscoveryRuntimeConfig`. The manager
keeps one bounded candidate snapshot for initial connection and reconnect.
Anti-entropy instead uses all active data connections, including inbound peers
and peers no longer in discovery, while `SyncHandle::active_connections()` exposes transport and
identity-verification details separately.

### Peer discovery API

`nx-core` publicly exports the discovery contract and all five initial
providers:

| Provider | Constructor input | Announcement | Update/removal source |
|---|---|---|---|
| `StaticDiscovery` | `Vec<String>` | unsupported | immutable |
| `BootstrapGossipDiscovery` | seed config + `BootstrapClientConfig` | required | seed refresh and bounded lease expiry |
| `MdnsDiscovery` | instance and cluster config | required | DNS-SD resolve/remove events |
| `DnsSrvDiscovery` | fully qualified SRV name | unsupported | DNS TTL refresh, empty response or expiry |
| `FileWatchDiscovery` | peer-file path | unsupported | periodic complete-file replacement |

Each `DiscoveryProvider` has a unique source ID and may add a coordinator-level
candidate TTL. `DiscoveryRuntimeConfig` supplies the cluster ID, optional local
advertised endpoint and aggregate candidate bound. Its defaults are cluster
`default`, no explicit advertised endpoint and 1024 candidates. Providers with
required announcement support make sync startup fail when the bound listener
cannot yield a concrete advertised endpoint.

`DiscoveryWatch` bundles an atomic snapshot with its subsequent bounded event
stream. Dynamic providers use one `DiscoveryChange::Observed` revision for a
complete ordered replacement with per-endpoint observation timestamps, rather
than publishing a temporary empty list. Lag or a revision gap invalidates the watch explicitly;
the coordinator resubscribes and atomically installs the new bundled snapshot.

Provider-specific defaults are:

| Provider | Refresh/retry defaults | Provider bounds |
|---|---|---|
| Bootstrap | refresh 20s; retry 500ms to 30s; stale after 120s | 32 seeds; 1024 candidates; 128 events |
| mDNS | daemon-driven TTL/removal | 1024 instances; 1024 candidates; 128 events |
| DNS-SRV | retry 5s; maximum refresh interval 300s | 1024 candidates; 128 events |
| File | poll 2s | 1 MiB file; 1024 candidates; 128 events |

#### Event capacity API

`DEFAULT_DISCOVERY_EVENT_CAPACITY` (128) and `MAX_DISCOVERY_EVENT_CAPACITY`
(4096) are public in both `nx_core::discovery` and the crate root. The
`event_capacity` fields in `BootstrapGossipDiscoveryConfig`,
`MdnsDiscoveryConfig`, `DnsSrvDiscoveryConfig` and `FileWatchDiscoveryConfig`
accept only `1..=MAX_DISCOVERY_EVENT_CAPACITY`. Their provider constructors
return `DiscoveryError::InvalidConfiguration` for zero or larger values,
including `usize::MAX`, before allocating channels/state, starting work or
performing provider I/O. mDNS applies the same capacity to announcement requests.
The limit counts event slots, not candidates or total bytes; Tokio may round
broadcast capacity up to a power of two, still no larger than 4096.

| Static constructor | Result and capacity policy |
|---|---|
| `StaticDiscovery::new(peers)` | `Self`, default capacity 128 |
| `StaticDiscovery::with_event_capacity(peers, capacity)` | `Self`, clamps to `[1, 4096]`; zero becomes one, oversized values become 4096 |
| `StaticDiscovery::try_with_event_capacity(peers, capacity)` | `Result<Self, DiscoveryError>`, rejects capacity outside `1..=4096` with `InvalidConfiguration` before channel allocation |

All static constructors preserve peer order and duplicates without truncation.
Capacity is a Rust provider API setting, not an additional CLI/TOML field.

Bootstrap uses the same `NodeId`, TLS configuration, message-size limit, socket
timeout and serialization policy as the runtime when its
`BootstrapClientConfig` is built. It authenticates the seed, but its returned
endpoints remain candidates that pass the normal connection handshake later.
mDNS scopes browse and announcement by cluster, DNS-SRV relies on the supplied
record name, and file/static providers report their configured runtime cluster.
In every case discovery scope is separate from TLS identity and allowlist
authorization.

The coordinator owns provider lifecycle. It starts watches before binding the
listener, announces only after the actual bound address is known, rolls back
providers and the listener on partial startup, and invokes every provider's
idempotent shutdown hook. Bootstrap withdrawal and mDNS goodbye are attempted
during shutdown; provider tasks are joined within the runtime's bounded
operation policy.

Explicit `request_shutdown()`/`shutdown()` is terminal for dynamic providers.
Unexpected exit may instead be recovered by a later discovery/watch operation,
but only after the old worker is joined and its cleanup completes successfully;
a finished worker or invalidated watch alone does not authorize restart. Fatal
worker errors and cleanup failures block restart. Cleanup remains owned if a
shutdown waiter is cancelled. Bootstrap conservatively tracks seeds before an
advertising query is awaited, including queries whose responses never arrive;
withdrawal is bounded best effort and does not promise remote delivery. mDNS
reports daemon cleanup acknowledgement errors, but an acknowledgement likewise
does not prove every LAN peer received the goodbye.

`Runtime::new_with_discovery` accepts the resolved `RuntimeDiscoveryConfig`
after the durable `NodeId` is loaded, then constructs the selected provider.
The bootstrap client inherits the runtime TLS, message-size, socket-timeout and
serialization settings. `Runtime::new` remains the backward-compatible static
constructor for Rust embedders.

For exact snapshot, expiry, ordering and security semantics, see the
[Peer Discovery Contract](/numax/design/discovery-contract/).

Since `v0.1.1`, its implementation is split by responsibility under `sync_manager/`:
orchestration in `manager.rs`, remote application in `apply.rs`, replication in
`replication.rs`, persistence in `storage.rs`, peer health in `peer.rs`, and persisted
schema evolution in `schema.rs` and `migration.rs`.

**What it owns:**
- In-memory CRDT registry (one state per CRDT key, all types)
- Op-log (bounded by `op_log_limit`) for anti-entropy replay
- Seen-ops cache (bounded by `seen_ops_limit`) and durable per-origin receipt
  frontiers for delayed-replay deduplication beyond cache eviction
- Anti-entropy scheduling loop
- Peer broadcast queue (bounded by `queued_ops_limit`)

**What it does not own:**
- TCP connections and TLS (delegated to `nx-net::Node`)
- CRDT data structures and merge logic (delegated to `nx-sync`)
- Sled store (shared `Arc<NxStore>` from the `Runtime`)

### SyncHandle

`SyncHandle` is a cheap clone of the local acceptance state and bounded
broadcast endpoint owned by `SyncManager`. Its public submission method owns the
reserve, persistence and enqueue sequence; direct Rust callers cannot access the
queue or a persist-only mutation primitive. Host API functions use the same
ordering internally: exhausted item slots or a closed queue reject the call
before storage. Byte admission follows persistence; a rejected delivery attempt
leaves the accepted operation recoverable through retained history or baseline.

```rust
let handle = state.sync_handle.as_ref().ok_or(ERR_SYNC_DISABLED)?;
handle.submit_gcounter_increment("visits", 1).await?;
```

Internally, successful persistence returns a crate-private `AcceptedLocalOp`;
only that type can enter the bounded broadcast queue. The broadcast loop only
batches and disseminates accepted operations. It has no datastore,
deduplication registry or op-log access; a failed send leaves the flushed replay
record available for recovery.

The [local acceptance contract](/numax/design/peer-discovery/#local-acceptance-and-durability)
defines the persistence, result, retry and failure semantics of local CRDT
mutations.

### Replication coverage

`SyncHandle::replication_progress()` returns bounded per-origin durable receipt
metadata: contiguous sequence, known-high sequence, sparse count,
`source_unavailable`, optional `unavailable_evidence` (source, interval and
request ID), and `baseline_required`. A known maximum can reveal a gap;
it does not advance the contiguous prefix. A missing replay source does not
exclude recovery from another source. Legacy baseline requirements persist
independently of new sequenced receipts. See [receipt coverage](/numax/design/peer-discovery/#operation-identity-and-receipt-coverage).
Unavailable evidence survives restart and is removed once its specific interval
is covered, even if a different gap remains.

### CRDT read-back methods

After `settle_for` or `serve`, `nx-cli` can read CRDT state via `Runtime`:

```rust
runtime.get_counter_value("counter:visits").await    // Option<u64>
runtime.get_pncounter_value("inventory:sku").await   // Option<i64>
runtime.get_lww_register_value("status:svc").await   // Option<Option<Vec<u8>>>
runtime.get_orset_elements("tags:item").await        // Option<Vec<String>>
runtime.get_lww_map_entries("settings:svc").await    // Option<Vec<(String, Vec<u8>)>>
runtime.get_rga_values("comments:doc").await         // Option<Vec<Vec<u8>>>
```

All return `None` when sync is disabled (used by `--print-*` flags in `nx-cli`).

---

## Host API

All host functions are registered in `Runtime::new` via `add_to_linker` calls:

```rust
host_api::log::add_to_linker(&mut linker)?;
host_api::db::add_to_linker(&mut linker)?;
host_api::time::add_to_linker(&mut linker)?;
host_api::crypto::add_to_linker(&mut linker)?;
host_api::system::add_to_linker(&mut linker)?;
host_api::net::add_to_linker(&mut linker)?;
host_api::crdt::add_to_linker(&mut linker)?;
```

Each file owns one group. They all follow the same pattern: read from guest linear memory,
do the work, write back to the output buffer, return byte count or error code.

| File | Functions registered |
|---|---|
| `host_api/log.rs` | `host_log`, `host_log_v2` |
| `host_api/db.rs` | `db_get`, `db_set`, `db_delete`, `db_exists`, `db_scan`, `db_scan_after`, `db_keys`, `db_keys_after` |
| `host_api/time.rs` | `time_now`, `time_monotonic` |
| `host_api/crypto.rs` | `random_bytes`, `hash_sha256`, `hash_blake3` |
| `host_api/system.rs` | `env_get`, `module_id`, `host_capabilities`, `event_emit`, `abort` |
| `host_api/net.rs` | `net_node_id`, `net_peers` |
| `host_api/crdt.rs` | all 18 CRDT functions |

For the full function signatures and behavior see [Host API](/numax/reference/host-api/).

### How to add a new host function (developer guide)

1. Add the raw FFI import to `nx-sdk/src/ffi.rs`.
2. Add the safe SDK wrapper in the appropriate `nx-sdk/src/*.rs` file.
3. Add the host implementation in the appropriate `nx-core/src/host_api/*.rs` file,
   following the read-from-guest-memory / write-to-output-buffer pattern.
4. Register it with `linker.func_wrap("nx", "function_name", ...)` inside `add_to_linker`.
5. Call `add_to_linker` from `Runtime::new`.
6. If it requires sync, check `state.sync_handle.is_some()` and return `ERR_SYNC_DISABLED` if not.
7. Write tests. For CRDT functions, add an E2E test under `sync_manager/tests/`.

---

## Observability

`ObservabilityServer` exposes a local HTTP endpoint when `RuntimeConfig.observability` is set.

`RuntimeMetrics` is an `Arc`-shared struct updated by the runtime and the sync manager.
It tracks readiness and basic counters accessible through the HTTP endpoint.

`metrics.set_ready(true)` is called after sync starts. `set_ready(false)` is called at shutdown start.

---

## Test coverage

Tests live in `runtime.rs` (`#[cfg(test)]` at the bottom), `sync_config.rs`, and
`sync_manager/tests/`.

| Test | What it covers |
|---|---|
| `serve_returns_immediately_when_sync_is_disabled` | `serve` is a no-op without sync |
| `serve_keeps_runtime_alive_until_shutdown` | `serve` blocks until signal, returns correct `ShutdownSignal` |
| `serve_returns_none_when_sync_is_disabled` | `serve_until_shutdown` returns `None` signal when sync off |
| `settle_returns_immediately_when_sync_is_disabled` | `settle_for` is a no-op without sync |
| `settle_waits_for_requested_duration_when_sync_is_enabled` | `settle_for` actually sleeps |
| `shutdown_with_timeout_flushes_store_without_sync` | store is flushed on shutdown |
| `run_module_reuses_compiled_module_for_same_bytes` | module cache works, count stays at 1 |
| `sync_runtime_reuses_persisted_node_id` | NodeId survives `Runtime` drop and re-open |
| `SyncConfig` tests | `is_enabled` requires listen addr, peers alone don't enable, all builder fields |

```bash
cargo test -p nx-core
```

---

## Related

Use this page together with the crates that feed into or are orchestrated by the runtime:

- [Host API](/numax/reference/host-api/) - full function reference for `host_api/`
- [nx-cli crate](/numax/reference/crates/nx-cli/) - builds `RuntimeConfig` and calls this crate
- [nx-sync crate](/numax/reference/crates/nx-sync/) - CRDT types consumed by the sync manager
- [nx-net crate](/numax/reference/crates/nx-net/) - networking delegated by the sync manager
- [Crates overview](/numax/reference/crates/) - full dependency graph
