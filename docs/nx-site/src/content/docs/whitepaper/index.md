---
title: Whitepaper
description: Numax vision, architecture and principles.
---


> **Note**
> This whitepaper describes **v0.1.8**, the latest stable Numax version.
> Compared to previous drafts, most of the `TODO`s have been resolved based on the code present in the repository. What remains open is explicitly labeled as *(Planned)* and tracked in the roadmap.
>
> **Status labels (consistent with the code):**
> - **(Implemented)**: present in the code, working and covered by tests.
> - **(Prototype)**: partially present; internal wiring or critical paths already verified, but not yet production-ready.
> - **(Planned)**: foreseen in the roadmap, not yet implemented.

>
> **Reference roadmap:** future work is tracked by release line and milestone in [Roadmap](/numax/roadmap/).

## Contents

- [1. Executive Summary](#1-executive-summary)
- [2. Context](#2-context)
- [3. Numax design principles](#3-numax-design-principles)
- [4. Numax Overview](#4-numax-overview)
- [5. System Architecture](#5-system-architecture)
- [6. Programming Model](#6-programming-model)
- [7. Test Suite](#7-test-suite)
- [8. Use Cases](#8-use-cases)
- [9. Where Numax stands](#9-where-numax-stands)
- [10. Limitations](#10-limitations)
- [11. Conclusions](#11-conclusions)
- [Appendix A - Repository structure](#appendix-a---repository-structure)
- [Appendix B - References](#appendix-b---references)

---

## 1. Executive Summary

### 1.1 The problem

Building distributed applications, today, is disproportionately complex compared to what most of these applications actually do.

For any logic that is even partially distributed, the developer has to compose:

- containers and orchestrators,
- external databases,
- ad-hoc synchronization systems,
- very different execution environments (browser, server, edge, IoT),
- chains of dependencies, permissions, versions, configurations.

The result is almost always the same: a fragile ecosystem, hard to understand end-to-end, expensive to maintain and poorly portable.

### 1.2 Numax

Numax is a **portable runtime written in Rust** designed to run distributed applications in a simple, safe and consistent way across different environments.

The architecture is based on three and only three components:

1. **Execution of WebAssembly modules in an isolated sandbox** *(Implemented)*
   Wasmtime as the engine, WASI preview1 as the I/O baseline, minimal and controlled host API under the `nx` namespace.

2. **Local embedded key/value datastore** *(Implemented)*
   Based on `sled`. State lives next to the computation: low latency, no external dependencies, native offline operation.

3. **Distributed state synchronization via CRDT + gossip** *(Implemented)*
   Nodes apply changes locally and exchange CRDT updates without a central coordinator. Replicas converge when they receive the same updates.

A guest can run once, react to events or serve a web application. The node
owns the datastore and peer connections, so an operator can replace a
reactive guest without restarting replication.

Numax is not a container, not an orchestrator, not a distributed database. It is a runtime: the minimum unit needed to execute distributed logic carrying state and synchronization with it.

### 1.3 The technological core

The principles that guide every technical choice:

- **Architectural simplicity as a guiding principle.** The runtime integrates only what is truly necessary: compute, local state, synchronization. Everything else stays optional or external.

- **State and code in the same environment.** The datastore is not a remote service: it is part of the runtime. Zero latency between computation and state, local ACID consistency, offline resilience as the default.

- **WASM as a portable unit of computation.** A single guest `.wasm` artifact can run on Numax nodes across server, edge and embedded environments without multiple application codebases.

- **CRDT instead of locks or distributed transactions.** Synchronization does not require centralized coordination: CRDTs guarantee automatic convergence even with latency, partitions and concurrent updates.

- **Offline operation as a native feature.** Every node is self-sufficient. When it comes back online, it reconciles through CRDTs without conflicts and without additional application code.

Numax does not claim to eliminate the complexity of the distributed domain: it **incorporates it into the runtime in a systematic way**, and rejects the self-imposed complexity that today dominates distributed systems development.

---

## 2. Context

### 2.1 Necessary complexity vs self-imposed complexity

Building distributed systems involves an irreducible share of complexity. A good part of what we see today in our stacks, however, does not come from the problem: it comes from the tools.

**Necessary complexity** - intrinsic to the domain:

- the network is unreliable, introduces delays, disconnections, partitions;
- multiple nodes can update the same state in parallel;
- clients can go offline and come back at arbitrary moments;
- execution environments are heterogeneous (browser, server, mobile, IoT).

These aspects **cannot be avoided**: they require robust data models and synchronization mechanisms.

**Self-imposed complexity** - added by tools, not by the problem:

- complex orchestrators even for small applications;
- chains of dependencies between services and external infrastructure;
- configuration fragmented across dozens of files (YAML, custom operators, charts);
- state delegated to remote databases even when a local replica would be more efficient;
- different toolchains per environment (dev, browser, edge, IoT).

This complexity is **largely avoidable**: it comes from the accumulation of general-purpose technologies applied to contexts where they are not essential.

### 2.2 Opportunity

WebAssembly and CRDTs, taken together, make it possible to rethink the foundation on which we build distributed systems:

- truly portable execution across architectures and environments,
- sandbox isolation by default,
- state synchronization founded on provable mathematical properties,
- lightweight runtimes, independent of a specific infrastructure.

Numax is born in this space.

---

## 3. Numax design principles

### 3.1 The three main elements

Numax integrates three components, and only three:

1. execution of WASM modules in a sandbox *(Implemented)*
2. always-available local datastore *(Implemented)*
3. distributed state synchronization *(Implemented)*

Everything else belongs to upper layers or external tools. The runtime stays intentionally minimal: this is a choice, not a missing feature.

### 3.2 Radical portability

A WASM guest module should be able to run without modifications on Numax nodes:

- on premise,
- in cloud,
- on edge nodes,
- on embedded devices.

This reduces environment-specific configurations, platform dependencies and conditional branching in the application code.

### 3.3 State close to computation

The runtime assumes that state must:

- be **local**, to guarantee speed and resilience;
- be **replicable** through explicit CRDT operations, unlike ordinary local key/value writes.

The datastore is therefore integrated into the runtime and does not depend on external components. The computation does not travel to the state: the state is already there.

### 3.4 Conflict-free synchronization

Replication relies on CRDT models that allow:

- concurrent updates without locks;
- provable eventual consistency;
- absence of conflicts requiring manual resolution.

The network is considered fallible by nature. Disconnections, latency and reconnections are **normal** conditions, not exceptional ones.

---

## 4. Numax Overview

### 4.1 Main components

The Rust workspace separates the following responsibilities:

| Crate | Status | Responsibility |
|-------|--------|----------------|
| **nx-core** | *Implemented* | WASM runtime (Wasmtime), sandboxing, host API, SyncManager orchestration |
| **nx-api** | *Implemented* | Application HTTP adapter and separate authenticated Management API |
| **nx-store** | *Implemented* | Persistent local key/value datastore (sled) |
| **nx-sync** | *Implemented* | Pure CRDT data structures, operations and node identity |
| **nx-net** | *Implemented* | TCP networking, message protocol, TLS 1.3 + mTLS |
| **nx-sdk** | *Implemented* | SDK to develop WASM guest modules |
| **nx-cli** | *Implemented* | Command line interface |

The separation keeps responsibilities clear and allows components to evolve independently.

### 4.2 Supported environments

Numax is designed to run as a native runtime on:

- servers (x86_64, ARM64),
- edge nodes,
- mobile (via native integration),
- IoT (ARM / RISC-V).

CI today verifies compilation and test execution on:

- Ubuntu (x86_64),
- macOS (x86_64, ARM64),
- Windows (x86_64).

### 4.3 Execution and data model

- **Compute**: a Numax node runs WASM modules in a sandbox, exposing a limited set of host APIs. *(Implemented)*
- **State**: each node maintains a persistent local key/value store based on sled. *(Implemented)*
- **Sync**: CRDT updates propagate through gossip. A successful local write does not confirm remote delivery.
- **Consistency**: replicas converge after receiving the same updates. A connected peer may still be catching up.
- **Fallible network**: the node tracks peer health, rotates contacts and uses bounded anti-entropy to repair gaps.

### 4.4 Security model & threat model

**Assumptions:**

- the network is potentially hostile (observation, MITM, packet injection, route hijack);
- nodes can be offline or intermittent;
- some peers may be malicious or unreliable.

**Security goals:**

- Compute isolation (WASM sandbox). *(Implemented)*
- Confidentiality and integrity of communications between nodes. *(Implemented - TLS 1.3)*
- Mutual peer authentication. *(Implemented - mTLS, NodeID derived from the hash of the certificate's public key)*
- Membership controlled via a trusted peer allowlist. *(Implemented)*
- Full channel resilience across all scenarios (replay, downgrade, advanced certificate pinning, automatic rotation). *(Prototype / Planned)*

**Implemented guardrails:**

| Resource | Limit |
|----------|-------|
| Key length | 1024 bytes |
| Value length | 1 MB |
| Output buffer | 10 MB |

All input coming from the guest is validated before being processed.

**Out of scope (today):**

- logical bugs in the application module;
- data poisoning if untrusted peers are accepted without a policy;
- host-level compromise (the loss of a node's private key requires external revocation/rotation).

---

## 5. System Architecture

High-level overview of the components and their interactions.

![Current Numax runtime architecture](/numax/diagrams/concepts/runtime-architecture.svg)

[Mermaid source for this diagram](/numax/diagrams/concepts/runtime-architecture.mmd)

The diagram shows the main components. For peer selection, K-fanout
dissemination and bounded anti-entropy, see [peer discovery and replication](/numax/design/peer-discovery/).

The host runtime is entirely **async, based on tokio**: WASM module execution, network I/O, store operations and CRDT operation propagation are coordinated by the same asynchronous scheduler. The **SyncManager**, implemented in `nx-core`, is the junction point between CRDT host API, local store and network: it receives the operations generated by the guest, materializes them on sled and propagates them to the active peers.

### 5.1 Numax Core - WASM Runtime *(Implemented)*

A one-shot invocation ends when its entry point returns. A reactive guest
keeps its Wasmtime `Store` across callbacks. The worker runs one callback
at a time, so a long-running request can delay event handling. The host
bounds execution and alternates between ready HTTP requests and events.
See the [event model](/numax/design/event-model/).

**Main responsibilities:**

- load and run WASM modules,
- manage the sandbox with strict isolation,
- expose host functions to the guest module,
- integrate WASI preview1 as the standard I/O baseline.

**Technologies:**

- Rust implementation,
- **Wasmtime** as the WASM engine,
- WASI preview1 as the system interface,
- **tokio** asynchronous runtime for the host.

**Characteristics:**

- strict isolation: the guest cannot access resources not explicitly granted;
- no implicit filesystem access;
- fast startup (typically below ten milliseconds);
- memory-safety guaranteed by Rust and the WASM model.

**Return code convention:**

Host functions return integers with precise semantics:

| Code | Constant | Meaning |
|------|----------|---------|
| `>= 0` | - | Success (for `db_get`: length of the read value) |
| `0` | `OK` | Success (for `db_set`, `db_delete`, CRDT host API) |
| `-1` | `ERR_NOT_FOUND` | Key not found |
| `-2` | `ERR_BUFFER_TOO_SMALL` | Output buffer too small, retry with a larger buffer |
| `-3` | `ERR_INTERNAL` | Internal runtime error |
| `-4` | `ERR_RESERVED_KEY` | Attempt to use a key reserved by the runtime |
| `-5` | `ERR_SYNC_DISABLED` | Sync operation requested but sync is not enabled |

This convention allows the guest to handle errors deterministically, without exceptions or panic.

**Security limits (guardrails):**

| Resource | Limit |
|----------|-------|
| Key length | 1024 bytes |
| Value length | 1 MB |
| Output buffer | 10 MB |
| Peer connections | 64 |
| Queued CRDT ops | 10000 |
| Wire message size | 16 MiB |
| Socket read/write timeout | 30s |

### 5.2 Numax Store - Local datastore *(Implemented)*

Numax Store provides a persistent local key/value store for each runtime instance.

**Implementation:**

The datastore is based on **sled**, an embedded database written in Rust that offers:

- on-disk persistence,
- atomic operations,
- high performance for mixed read/write workloads,
- no external configuration required.

**API (Rust side):**

```rust
impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError>
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError>
    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<(), StoreError>
    pub fn delete(&self, key: &[u8]) -> Result<(), StoreError>
    pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError>
}
```

**API (WASM guest side, via nx-sdk):**

```rust
use nx_sdk::db;

let value: Option<Vec<u8>> = db::get("my_key")?;
db::set("my_key", b"my_value")?;
db::delete("my_key")?;
```

The SDK automatically handles serialization, buffers and retries in case of `ERR_BUFFER_TOO_SMALL`.

**Properties:**

- local ACID for individual operations;
- atomic get/set/delete;
- no explicit locking required from the caller;
- data persistent across runtime restarts.

### 5.3 Numax Sync - Distributed replication

Numax Sync is responsible for replicating state between nodes. The fundamental primitives are implemented and covered by tests, including the end-to-end wiring of the SyncManager and multi-process CLI flows.

**Components:**

**NodeId** *(Implemented)* - uniquely identifies a node. In TLS mode, the NodeId is **deterministically derived from the hash of the certificate's public key**: a node's identity is its key.

**Op and OpId** *(Implemented)* - CRDT operations that are serializable and transportable between nodes.

```rust
pub struct Op {
    pub id: OpId,           // Unique identifier of the operation
    pub origin: NodeId,     // Node that generated the operation
    pub timestamp: u64,     // Logical timestamp
    pub kind: OpKind,       // Operation type (e.g. GCounterIncrement)
}
```

Operations are serializable for transport over the network. The current wire protocol is length-prefixed and format-tagged: bincode is the default production format, while JSON remains available through `--debug-protocol`.

**GCounter (Grow-only Counter)** *(Implemented)* - the first implemented CRDT, a distributed counter that only supports increments. Each node owns its own "slot" and can only increment that one.

```rust
pub struct GCounter {
    counts: HashMap<String, u64>,  // NodeId -> local value
}
```

The total value is the sum of all slots: `value() = Σ counts[node]`.

**Guaranteed and verified CRDT properties:**

1. **Commutativity** - `merge(A, B) == merge(B, A)`
2. **Associativity** - `merge(merge(A, B), C) == merge(A, merge(B, C))`
3. **Idempotency** - `merge(A, A) == A`

Verified by dedicated tests in the `nx-sync` suite.

**Merge operation:**

```rust
pub fn merge(&mut self, other: &GCounter) {
    for (node, &value) in &other.counts {
        let entry = self.counts.entry(node.clone()).or_insert(0);
        *entry = (*entry).max(value); // Takes the maximum per slot
    }
}
```

**Overflow protection:** increments use `saturating_add` to saturate at `u64::MAX` instead of overflowing.

**SyncManager** *(Implemented)* - async component that integrates CRDT, store and network:

- receives operations from the guest via the CRDT host API,
- materializes the CRDT state on sled,
- propagates operations to active peers through nx-net,
- covered by end-to-end E2E tests.

In `v0.1.1`, the former monolithic implementation was split under
`nx-core/src/sync_manager/` into focused modules for orchestration, operation
application, replication, storage, peer health, schema handling and migration.
This is an architectural cleanup: replication behavior remains covered by the
same end-to-end flows.

**Hydration** *(Implemented)* - on startup, the runtime rebuilds the in-memory GCounter registry from durable CRDT state/op-log data, with materialized sled totals retained as a fallback. Dedup metadata is also persisted so recent duplicate remote operations after restart do not double count.

**CRDTs available in the actual last version:**

| Type | Description | Status |
|------|-------------|--------|
| PNCounter | Counter with increments and decrements | *Implemented* |
| LWW-Register | Last-writer-wins register | *Implemented* |
| ORSet | Set with observed add/remove | *Implemented* |
| LWW-Map | Map with LWW semantics | *Implemented* |
| RGA | Replicated Growable Array (sequences) | *Implemented* |

### 5.4 Numax Net - Networking

Numax Net handles communication between nodes for state synchronization.

**Architecture:** peer-to-peer. Each node can communicate directly with other nodes without a central server. TCP transport, **TLS 1.3 with mTLS** available and recommended.

**Message protocol:** length-prefixed, dual-mode serialization. The first four
bytes are a big-endian payload length. The payload starts with a one-byte
serialization format tag, followed by either JSON or bincode encoded message
data. Bincode is the default production format; JSON is selected with
`--debug-protocol` for inspectability.

![Peer framing consists of a four-byte payload length, a one-byte format tag and the encoded message.](/numax/diagrams/reference/wire-frame.svg)

**Implemented message types:**

| Message | Direction | Description |
|---------|-----------|-------------|
| `Hello` | Client → Server | Initial handshake with NodeId, protocol version, supported formats and preferred format |
| `HelloAck` | Server → Client | Handshake confirmation with selected serialization format |
| `PushOps` / `PullSince` | Bidirectional | Legacy public codec helpers; replication uses sequenced history instead |
| `PushOpsAck` | Bidirectional | Legacy acknowledgement variant; the current sync path does not use it to confirm receipt or durability |
| `Ping` / `Pong` | Bidirectional | Transport keepalive; not a correlated membership probe |
| `History` | Bidirectional | Sequenced pushes, summaries, replay and bounded baseline recovery |
| `ControlHello` / `ControlAck` | One-shot RPC | Independent membership exchange and correlated direct/indirect probing |
| `BootstrapHello` / `BootstrapAck` | One-shot RPC | Bounded endpoint discovery; candidates require a separate admission handshake |

**Protocol versioning:** peers exchange their wire protocol version during
handshake and reject mismatches before admission or CRDT exchange. See
[wire versioning](/numax/design/wire-versioning/) for the compatibility policy.

**Networking features:**

- TCP, optional TLS/mTLS, identity checks and serialization negotiation;
- bounded connections, queues, frames, byte budgets and socket deadlines;
- static, bootstrap, mDNS, DNS-SRV and file discovery;
- SWIM/Lifeguard membership with independent control traffic;
- K-fanout dissemination, rotating neighbors and recovery contacts;
- load/RTT adaptation, jitter and bounded retry work;
- persisted operation identity, sequenced replay and bounded baseline recovery;
- runtime manual peer registration and separate candidate, membership,
  connection and recovery introspection.

### 5.5 Channel security *(Implemented)*

Numax assumes a hostile network: the transport can be observed, altered or redirected. Encrypted and authenticated communication requires TLS/mTLS configuration; plaintext transport is also supported.

**With TLS/mTLS configured:**

- **Confidentiality** - TLS 1.3 encrypts all traffic between nodes.
- **Integrity** - TLS 1.3 protects against payload tampering.
- **Mutual authentication** - mTLS: each node presents a certificate and verifies the peer's.
- **Verifiable identity** - the `NodeId` is derived from the hash of the certificate's public key. A node's identity cannot be forged without its private key.
- **Controlled membership** - explicit allowlist of accepted NodeIds/peers.
- **Forward Secrecy** - provided by TLS 1.3 cipher suites.

**Dedicated CLI flags:** `--tls-cert`, `--tls-key`, `--tls-ca`, `--allowed-peers`, `--tls-insecure` (the latter only for local development).

**Out of scope for now:**

- automatic certificate rotation;
- advanced certificate pinning;
- complete channel hardening for all operational scenarios (object of work in subsequent phases).

### 5.6 Numax SDK *(Implemented)*

For application HTTP, the SDK's `on_request!` macro exposes the guest
callback. The handler borrows the request and returns an owned response.
The host handles HTTP framing and enforces size and time limits. Serving
requests does not grant outbound HTTP access.

The SDK provides an ergonomic interface to develop WASM guest modules.

**Available modules:**

| Module | Functionality |
|--------|---------------|
| `nx_sdk::db` | Access to the datastore (get, set, delete) |
| `nx_sdk::log` | Structured logging toward the host |
| `nx_sdk::crdt::gcounter` | Ergonomic API to increment and read distributed GCounters |

**Example: distributed counter**

```rust
use nx_sdk::{log, crdt::gcounter};

#[no_mangle]
pub extern "C" fn run() {
    log::info("Module started");

    if let Err(e) = gcounter::inc("visits", 1) {
        log::error(&format!("inc error: {:?}", e));
        return;
    }

    match gcounter::value("visits") {
        Ok(v) => log::info(&format!("visits = {}", v)),
        Err(e) => log::error(&format!("read error: {:?}", e)),
    }
}
```

**Automatic buffer handling:** the SDK transparently handles the `ERR_BUFFER_TOO_SMALL` case by reallocating and retrying the call, so the developer never has to think about buffer sizes.

### 5.7 Numax CLI *(Implemented)*

`nx run --reactive` starts an event-driven guest without an HTTP listener.
`nx run --serve-http` explicitly grants `network.serve` and defaults to
loopback. The guest routes requests; the application listener does not
expose the Management API. Both modes accept `--reload-socket` to enable
`nx reload` through a private local endpoint. See the
[CLI reference](/numax/reference/cli/#reactive-http).

The CLI is the main interface to run a Numax node.

```bash
# Runs a WASM module once
nx run <module.wasm>

# Runs with a custom data directory
nx run <module.wasm> --datastore-path ./my-data

# Runs with a TOML configuration file
nx run <module.wasm> --config ./numax.toml

# Generates, validates and inspects a TOML configuration file
nx config init --output numax.toml
nx config validate --config numax.toml
nx config show --config numax.toml --effective

# Runs with the observability endpoint enabled
nx run <module.wasm> \
    --observability-listen 127.0.0.1:9100 \
    --log-level info \
    --log-format json

# Runs as a sync-enabled node
nx run <module.wasm> \
    --listen 0.0.0.0:9000 \
    --peer 192.168.1.10:9000 \
    --peer 192.168.1.11:9000 \
    --datastore-path ./node-data

# Uses JSON instead of bincode for the sync wire protocol
nx run <module.wasm> \
    --listen 0.0.0.0:9000 \
    --peer 192.168.1.10:9000 \
    --debug-protocol

# Runs a bounded sync demo and prints a final GCounter value
nx run <module.wasm> \
    --listen 0.0.0.0:9000 \
    --peer 192.168.1.10:9000 \
    --wait-before-run 1500ms \
    --settle-for 2s \
    --print-gcounter counter:visits

# Adds mTLS and peer allowlisting to a sync node
nx run <module.wasm> \
    --listen 0.0.0.0:9000 \
    --tls-cert ./certs/node.crt \
    --tls-key ./certs/node.key \
    --tls-ca ./certs/ca.crt \
    --allowed-peers id1,id2,id3
```

**Main options:**

| Flag | Description |
|------|-------------|
| `--datastore-path` | Directory for persistent data |
| `--config` | TOML configuration file |
| `--observability-listen` | Enable `/metrics`, `/health` and `/ready` on the given address |
| `--log-level` | Logging level: `trace`, `debug`, `info`, `warn`, `error` |
| `--log-format` | Logging format: `text` or `json` |
| `--listen` | Address on which to accept peer connections and enable sync |
| `--peer` | Initial peer address (repeatable) |
| `--debug-protocol` | Use JSON for the sync wire protocol instead of production bincode |
| `--wait-before-run` | Bounded pre-run window for peer handshakes |
| `--settle-for` | Bounded post-run window for replication and remote apply |
| `--print-gcounter` | Print a final host-side GCounter value |
| `--shutdown-timeout` | Maximum graceful shutdown duration (default 30s) |
| `--tls-cert` / `--tls-key` / `--tls-ca` | TLS material for mTLS |
| `--allowed-peers` | Allowlist of accepted peer NodeIDs |
| `--tls-insecure` | Disables TLS (local dev only) |

The configuration file is the production-friendly alternative to long CLI
commands. It supports the runtime sections that are usually stable per node:

```toml
[storage]
datastore_path = "./node-data"

[network]
listen = "0.0.0.0:9000"
peers = ["192.168.1.10:9000", "192.168.1.11:9000"]
serialization_format = "bincode"

[tls]
cert = "./certs/node.crt"
key = "./certs/node.key"
ca = "./certs/ca.crt"
allowed_peers = ["node-id-1", "node-id-2"]
insecure = false

[limits]
max_peers = 64
queued_ops_limit = 10000
op_log_limit = 10000
seen_ops_limit = 100000
max_message_size = "16MiB"
socket_timeout_secs = 30
reconnect_initial_delay = "500ms"
reconnect_max_delay = "30s"
peer_dead_after_failures = 3
anti_entropy_interval = "30s"

[observability]
listen = "127.0.0.1:9100"
log_level = "info"
log_format = "text"
request_timeout_secs = 5

[discovery]
mode = "static"
```

The supported sections are `[network]`, `[tls]`, `[storage]`,
`[observability]`, `[limits]` and `[discovery]`. Runtime precedence is:
CLI flags, then `NX_*` environment variables, then the TOML file, then runtime
defaults. This keeps configuration reproducible without preventing local
overrides during development or tests.

The same limit values are the runtime defaults when no config file is provided.
The observability endpoint is opt-in: without `--observability-listen` or
`[observability].listen`, no observability endpoint is opened. Application
HTTP and management have separate listeners.

The endpoint exposes:

| Path | Meaning |
|------|---------|
| `/metrics` | Prometheus-compatible text metrics |
| `/health` | Liveness |
| `/ready` | Readiness |

The first metric set is deliberately operational:
operation counts, connected peers, last sync latency, sync errors,
observability request/error counters, peer connect/disconnect counters,
broadcast batch/op counters and local store size.

### 5.8 Topology: epidemic gossip

Numax does not assume a ring topology (e.g. `n1→n2→n3→…`): it would be fragile, the failure of one node would break the chain.

The model is **peer-to-peer with gossip**:

- discovery supplies candidates; admission, SWIM/Lifeguard membership and transport connectivity are distinct;
- K-fanout limits dissemination to selected peers rather than broadcasting every update to every connection;
- each operation has a unique identifier (`OpId`) to **deduplicate** and prevent loops.

Rotating contacts and bounded anti-entropy complement gossip when a peer misses updates.

### 5.9 Resilience: node down, intermittent network, reconnection *(Implemented)*

The network is considered fallible by nature. The implemented countermeasures
for configured peers are:

When a peer becomes unreachable:

- timeout and retry with **exponential backoff**;
- peer health tracking with suspect/dead state after repeated failures;
- peer rotation across configured peers when slots are available.

When a node comes back:

- re-establishment of connections with known peers;
- **anti-entropy** using history summaries, sequenced replay and bounded baseline transfer to recover missing updates;
- durable CRDT state/op-log hydration on restart;
- persisted bounded dedup metadata to avoid recent duplicate remote operations
  after restart;
- convergence to the same state thanks to CRDT properties.

---

## 6. Programming Model

### 6.1 WASM modules as units of computation *(Implemented)*

A Numax application is composed of one or more WASM modules that:

- execute pure application logic,
- read/write to the local datastore via host API,
- publish and receive CRDT updates via dedicated host API,
- optionally handle inbound HTTP requests when the operator grants serving.

Reactive modules export `init` and `shutdown` and can handle remote CRDT
operations, timers, peer transitions and direct messages. HTTP guests also
export `memory` and `on_request`. See the [HTTP contract](/numax/design/http-serving/).

A one-shot module can instead export `run` with this signature:

```rust
#[no_mangle]
pub extern "C" fn run() {
    // application logic
}
```

### 6.2 Host API exposed to modules

**Import namespace:** `"nx"`. All host functions are imported from the `"nx"` namespace; the SDK provides type-safe wrappers.

**Database** - *(Implemented)*

| Function | Signature | Status |
|----------|-----------|--------|
| `db_get` | `(key_ptr: u32, key_len: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |
| `db_set` | `(key_ptr: u32, key_len: u32, val_ptr: u32, val_len: u32) -> i32` | *Implemented* |
| `db_delete` | `(key_ptr: u32, key_len: u32) -> i32` | *Implemented* |
| `db_exists` | `(key_ptr: u32, key_len: u32) -> i32` | *Implemented* |
| `db_scan` | `(prefix_ptr: u32, prefix_len: u32, cursor: u64, limit: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |
| `db_scan_after` | `(prefix_ptr: u32, prefix_len: u32, start_after_ptr: u32, start_after_len: u32, limit: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |
| `db_keys` | `(prefix_ptr: u32, prefix_len: u32, cursor: u64, limit: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |
| `db_keys_after` | `(prefix_ptr: u32, prefix_len: u32, start_after_ptr: u32, start_after_len: u32, limit: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |

**Logging** - *(Implemented)*

| Function | Signature | Status |
|----------|-----------|--------|
| `host_log_v2` | `(level: u32, msg_ptr: u32, msg_len: u32) -> ()` | *Implemented* |

Log levels: 0 = trace, 1 = debug, 2 = info, 3 = warn, 4 = error.

**CRDT** - *(Implemented)*

| Function | Signature | Status |
|----------|-----------|--------|
| `crdt_gcounter_inc` | `(key_ptr: u32, key_len: u32, delta: u64) -> i32` | *Implemented* |
| `crdt_gcounter_value` | `(key_ptr: u32, key_len: u32, out_ptr: u32, out_cap: u32) -> i32` | *Implemented* |

Increment operations are persisted as CRDT state/op-log metadata, materialized on sled and propagated to peers through the SyncManager. In the absence of sync enabled, the functions return `ERR_SYNC_DISABLED` (-5).

**Extended Host API** - *(Implemented)*

| Function | Description | Status |
|----------|-------------|--------|
| `time_now` | Current Unix timestamp in milliseconds | *Implemented* |
| `time_monotonic` | Monotonic milliseconds for elapsed-time measurements | *Implemented* |
| `random_bytes` | Cryptographically secure random bytes | *Implemented* |
| `hash_sha256` | SHA-256 digest | *Implemented* |
| `hash_blake3` | BLAKE3 digest | *Implemented* |
| `env_get` | Filtered environment variable reading (`NX_*`, `NUMAX_*`) | *Implemented* |
| `module_id` | Current module identifier | *Implemented* |
| `abort` | Terminate guest execution with an error message | *Implemented* |
| `host_capabilities` | Query exposed host APIs | *Implemented* |
| `event_emit` | Emit a named runtime event | *Implemented* |
| `net_node_id` | Local sync NodeId | *Implemented* |
| `net_peers` | Connected sync peers | *Implemented* |
| `http_fetch` | HTTP request with whitelist | *Planned* |

### 6.3 Configuration and Deployment *(Prototype)*

Deployment consists in shipping a `.wasm` file and one node configuration file.
The CLI still accepts flags for local overrides, but stable node settings can
live in TOML and be validated before launch.

```toml
[storage]
datastore_path = "./node-data"

[network]
listen = "0.0.0.0:9000"
peers = ["10.0.0.2:9000", "10.0.0.3:9000"]
serialization_format = "bincode"

[tls]
cert = "./certs/node.crt"
key = "./certs/node.key"
ca = "./certs/ca.crt"
allowed_peers = ["node-id-1", "node-id-2", "node-id-3"]
insecure = false

[limits]
max_peers = 64
queued_ops_limit = 10000
op_log_limit = 10000
seen_ops_limit = 100000
max_message_size = "16MiB"
socket_timeout_secs = 30
reconnect_initial_delay = "500ms"
reconnect_max_delay = "30s"
peer_dead_after_failures = 3
anti_entropy_interval = "30s"

[observability]
listen = "127.0.0.1:9100"
log_level = "info"
log_format = "text"
request_timeout_secs = 5

[discovery]
mode = "static"
```

```bash
nx config validate --config node.toml
nx config show --config node.toml --effective
nx run app.wasm --config node.toml
```

Runtime precedence is deterministic: CLI flags > `NX_*` environment variables
> TOML file > defaults.

---

## 7. Test Suite

The [multiprocess tests](https://github.com/GianIac/numax/blob/main/crates/nx-cli/tests/multiprocess_smoke.rs)
exercise guest replacement at the same address and three-node todo
convergence. These checks are distinct from measuring UI latency on a LAN.

The project includes an automated test suite that covers runtime, store, CRDT, networking, host APIs, serialization and end-to-end sync flows.

**Current coverage:** more than **1k+ test cases** across unit, integration and end-to-end flows, distributed across the workspace crates (`nx-core`, `nx-store`, `nx-sync`, `nx-net`, `nx-sdk`, `nx-cli`) and the SyncManager E2E flows. Long-running smoke/load scenarios are kept behind ignored tests or Cargo bench runners so the default suite remains fast.

**Specific CRDT tests** - explicitly verify the mathematical properties:

- `test_gcounter_merge_commutativity` - `merge(A, B) == merge(B, A)`
- `test_gcounter_merge_associativity` - `(A⊕B)⊕C == A⊕(B⊕C)`
- `test_gcounter_merge_idempotency` - `A⊕A == A`
- `test_gcounter_overflow_protection` - saturation instead of overflow

**SyncManager E2E tests** - verify that an operation generated by the WASM guest is materialized on sled and correctly propagated to peers.

**CI/CD:** GitHub Actions runs the pipeline on every push/PR on Ubuntu, macOS, Windows. Main jobs:

1. `check` - compilation check
2. `fmt` - code formatting check
3. `clippy` - Rust linter
4. `test` - full test suite execution
5. `build-wasm` - compilation of WASM examples

**Load testing and profiling** - reproducible load tests emit JSON reports for:

- single-node store throughput: 10k ops/sec for 1 hour
- 3-node continuous sync: 1k ops/sec per node
- 10-node full mesh sync: 100 ops/sec per node
- chaos restart runner: continuous load with follower restart every 60s

The reports capture throughput, p50/p95/p99 latency, convergence time and
restart count for chaos runs. Pull requests also run the 3-node
sync benchmark three times and compare its median p99 latency, throughput, and
RSS against a baseline calibrated on `main`. The comparison is blocking with
relative thresholds and absolute floors to limit false positives from
numerically irrelevant changes. A separate Ubuntu CI path produces opt-in CPU
flamegraphs with `pprof-rs` and load-phase heap profiles with `dhat`.

---

## 8. Use Cases

The examples below use the runtime's local storage, CRDT and guest execution APIs.

### 8.1 Distributed counters and metrics (example: `distributed_counter`)

**Problem.** You need global counters - visits, events, likes, throttle counters - on geographically distributed nodes, without a single point of centralization.

**Why Numax.** A GCounter CRDT guarantees that each node can increment its own slot locally, without coordination, and that totals converge automatically. No central database, no distributed locks.

**What you need today.** A WASM module that calls `crdt_gcounter_inc` / `crdt_gcounter_value` via the SDK; multiple `nx run` instances with `--listen` / `--peer`, optionally protected by mTLS. This is exactly what the `distributed_counter` example in the repo does.

### 8.2 Voting, polling, distributed tally (example: `vote_tally_tls`)

**Problem.** Aggregating counts (votes, reports, choices) coming from independent nodes - typically in environments where trust between nodes must be verified and the channel cannot be considered secure.

**Why Numax.** GCounter for the counts + mTLS with allowlist to guarantee that **only authorized peers** can contribute. The peer's identity is its key (NodeID = hash of the public key): an unauthorized peer cannot inject votes by impersonating another.

**What you need today.** A WASM module that increments the counter corresponding to the chosen vote + `nx run` nodes with TLS, certificates for each node and `--allowed-peers`. This is exactly the scenario of the `vote_tally_tls` example.

### 8.3 Edge computing with local state and reconciliation

**Problem.** On edge nodes (industrial gateways, physical stores, vehicles, remote infrastructure) you want to run application logic **close to the data**, maintaining state even if the connection toward the "center" is intermittent.

**Why Numax.** State lives in the sled store of the edge node, always available locally. Operations are replicated to peers (other edge nodes or backhaul nodes) as soon as the network is available. CRDT properties guarantee that, once reconnected, the node loses or duplicates nothing.

The compute is portable across Numax nodes: the same `.wasm` module can run on an ARM gateway and on a cloud server for central rollup.

### 8.4 Offline-first and collaborative applications

**Problem.** Applications that must work without a connection (collaborative notes, distributed configurations, field applications, maritime/aerial/rural devices) and reconcile when they come back online, without imposing manual conflict resolution.

**Why Numax.** Each node can accept local updates while disconnected. CRDTs
provide merge rules for counters, registers, sets, maps and ordered sequences.

In [Collaborative Todo](/numax/roadmap/#roadmap-v018),
three nodes serve a browser UI backed by a replicated LWW-Map. Create a
todo on one node, observe it on the others, then replace one guest. The
same URL serves a different UI while the existing todos remain available.

---

## 9. Where Numax stands

Numax is easy to describe by **difference**.

- **It is not Kubernetes.** It does not orchestrate containers, it does not manage workloads on clusters, there is no control plane. Numax is a single binary that runs WASM modules. If Kubernetes answers "how do I orchestrate hundreds of services?", Numax answers a prior question: "why do I need hundreds of services to do one distributed thing?".

- **It is not Redis (nor a distributed database).** It is not a remote service you query. State does not live "somewhere on the network": it lives **inside the runtime**, next to the code that uses it. Replication happens between peer runtimes, not between client and server. (ps: I love redis)

- **It is not Deno or another "edge JavaScript" runtime.** Those runtimes bring a language everywhere. Numax brings **logic + state + synchronization** everywhere, in a single coherent model. The language is a detail: the unit is the WASM module, agnostic with respect to its source.

- **It is not a CRDT framework.** Yjs, Automerge and similar are excellent libraries, but they are libraries: they leave the developer to design transport, persistence, identity, sandbox. Numax incorporates all of this into a runtime and provides CRDT structures as **first-class primitives** accessible to the guest via host API.

**What Numax is, then.** A **minimal portable runtime** that combines, in a single process, the three elements needed to build distributed applications: isolated compute (WASM), local state (sled), coordination-free synchronization (CRDT + gossip).

The idea is simple and radical: **run distributed applications without building a distributed infrastructure**.

### A note on the AI era

Numax itself was largely written using artificial intelligence. It would be hypocritical to pretend otherwise, and that is not the point: AI today is a working tool, exactly as a compiler, a debugger or an editor are. The interesting question is not whether AI is used to build software, but what is being built.

And here Numax does something different from much of the software that is born in this "season". It does not generate, does not predict, does not classify. It is not yet another interface on top of a model. It solves a structural problem, the one of those who build distributed software, that exists regardless of AI and that, if anything, AI makes more urgent: today's systems must coordinate models, data and compute across edge, cloud and devices, in a reliable and portable way.

Numax is not AI. It is one of the things that AI can, comfortably, run on top of.

**Numax is a runtime for those who want to build distributed systems without building a distributed infrastructure.**

---

## 10. Limitations

- **Hot reload can interrupt HTTP briefly.** During the switch, requests may
  receive `503` before dispatch. The host dispatches each request to at most
  one instance and never retries it automatically. Losing the response does
  not undo a write. Memory, globals and missed events do not transfer.

- **Recovery is bounded.** Rediscovery alone cannot restore missing state. Recovery depends on available history and baseline transfer. Local startup readiness is not peer or CRDT convergence.
- **Deduplication is bounded.** Recent duplicate remote operations are prevented across restart, but this is not an infinite causal history. Stronger guarantees would require a fuller durable op-log/causal metadata strategy.
- **TLS/mTLS is implemented, but not yet hardened for all scenarios.** It is solid enough for controlled scenarios (dev, lab, defined deployments); the full hardening (rotation, advanced pinning, extreme hostile scenarios) continues.
- **Observability is operational but intentionally small.** Structured logs, Prometheus-compatible metrics, health checks, a ready-made Prometheus/Grafana stack, a Grafana dashboard and PromQL examples are available. Deeper tracing and richer built-in dashboards remain future work.
- **Compatibility has separate boundaries.** Wire protocol, persisted schema and guest ABI evolve independently. Choosing JSON instead of Bincode does not bypass peer version checks.
- **Available CRDTs are still expanding.** GCounter, PNCounter, LWW-Register, ORSet, LWW-Map and RGA are implemented; additional CRDT families remain future work.
- **It does not replace complex orchestrators.** It is not designed to manage extensive clusters or highly scalable deployments with advanced scheduling.
- **Not optimized for CPU-bound workloads.** The focus is I/O and coordination, not intensive computation.
- **Data models must be compatible with CRDTs.** Patterns based on locks or strong distributed transactions do not map directly.

The [discovery contract](/numax/design/discovery-contract/)
adds explicit freshness, lifecycle and resource boundaries: observations retain
their timestamps across cached snapshots; anti-entropy uses active connections
on a cadence independent of discovery churn; Numax bounds mDNS retained
contributions globally, but `mdns-sd 0.21` exposes no configurable internal
cache bound. Bounded unregister/shutdown acknowledgements do not guarantee LAN
receipt of goodbye packets. NAT/WAN remains an open decision, not an adopted
traversal design.

---

## 11. Conclusions

Numax proposes a unified runtime that combines:

- safe and portable execution via WebAssembly,
- integrated local datastore for state close to computation,
- distributed synchronization based on CRDT and gossip,
- node identity and encrypted channel founded on mTLS.

The goal is not to replicate the existing ecosystem, but **to reduce the self-imposed complexity** that today dominates distributed systems development, while preserving control over the necessary complexity of one's own domain.

The separation between guest and node makes it possible to replace application
code while the datastore, peer transports and replication keep running.
If compilation or export validation fails, the old guest continues serving.
If replacement startup fails, the old guest resumes, but confirmed writes
are not rolled back. See the [hot reload contract](/numax/design/hot-reload/).

What is still missing is declared explicitly and tracked in the roadmap. Subsequent iterations will refine details, practical examples, comparisons and experimental results.

For changes shipped in each build, see the [release notes](https://github.com/GianIac/numax/releases).

In closing, I love software and I love numax.

---

## Appendix A - Repository structure

| Path | Contents |
| --- | --- |
| `Cargo.toml` | Rust workspace manifest. |
| `crates/nx-core/` | WASM runtime, host API, discovery, membership and replication. |
| `crates/nx-api/` | Application HTTP adapter and separate authenticated Management API. |
| `crates/nx-store/` | Local sled datastore. |
| `crates/nx-sync/` | CRDT structures and operation types. |
| `crates/nx-net/` | Peer transport, framing and TLS/mTLS. |
| `crates/nx-sdk/` | WASM guest SDK. |
| `crates/nx-cli/` | CLI, configuration and service composition. |
| `examples/` | Guest modules and distributed examples for counters, inventory, registers, sets, maps and sequences. |
| `fuzz/` | Fuzz targets with a separate Cargo lockfile. |
| `docs/nx-site/` | Starlight documentation site, reference and roadmap. |
| `docs/api/openapi.yaml` | Management API contract. |
| `docs/development/` | Contributor validation procedures and recorded experiments. |
| `LICENSE` | Project license. |

---

## Appendix B - References

- WebAssembly: https://webassembly.org/
- WASI: https://wasi.dev/
- Wasmtime: https://wasmtime.dev/
- sled: https://sled.rs/
- CRDT: Shapiro et al., *A comprehensive study of Convergent and Commutative Replicated Data Types*
