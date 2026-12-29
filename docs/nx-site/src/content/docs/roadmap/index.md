---
title: Roadmap
description: Current status and planned versions.
---


> **Note on the mutability of this roadmap:**
>
> This roadmap can change, even significantly, based on:
> - community feedback (issues, discussions, real-world usage),
> - technical constraints that emerge during implementation,
> - external dependencies (Wasmtime, sled, the WASM/WASI ecosystem, Component Model standard),
> - new ideas, opportunities, or simply how one wakes up in the morning with a better intuition.
>
> **Proposing changes**: anyone can open a **Pull Request against this roadmap page** to:
> - suggest a new item in a future version,
> - move an item between versions with motivation,
> - flag a risk or dependency that justifies a change in priority,
> - propose a completely new version.
>
> Roadmap PRs are **as welcome as code PRs** !

---

## Status and goal

- **Latest published version**: [GitHub Releases](https://github.com/GianIac/numax/releases/latest). A checked milestone does not imply a published binary.
- **Final goal of the cycle**: stable `v0.2.0`.
- **Philosophy of intermediate releases**: every `0.1.x` is a **stable and usable** release. Capabilities are added incrementally without sacrificing quality.

Unlike `v0.1.0` (declared for non-critical workloads), `v0.2.0` must guarantee:
- **dynamic peer discovery** without manual configuration,
- a **reactive event model**, no longer just `run()` one-shot,
- granular **capability-based security** with per-module quotas,
- **complete operability** (snapshot, restore, replay, diff, hot reload),
- **wire and schema versioning** with documented compatibility,
- **hardened supply chain** (signatures, SBOM, continuous fuzzing),
- **complete observability** (metrics, dashboard, TUI).

---

## Version map

| Version | Theme | Status |
|---|---|---|
| [`v0.1.0`](#roadmap-v010) | First production-ready + Documentation, Distribution & Configuration | released |
| [`v0.1.1`](#roadmap-v011) | Architectural Cleanup & Versioning | released |
| [`v0.1.2`](#roadmap-v012) | Performance & Profiling | released |
| [`v0.1.3`](#roadmap-v013) | Supply Chain & Fuzzing | released |
| [`v0.1.4`](#roadmap-v014) | Management API | released |
| [`v0.1.5`](#roadmap-v015) | Peer Discovery - Foundations | released |
| [`v0.1.6`](#roadmap-v016) | Peer Discovery - SWIM & Gossip K-fanout | released |
| [`v0.1.7`](#roadmap-v017) | Reactive Module Model - Events | released |
| [`v0.1.8`](#roadmap-v018) | Reactive Module Model - HTTP & Hot Reload | implemented |
| [`v0.1.9`](#roadmap-v019) | Capability-Based Security | planned |
| [`v0.1.10`](#roadmap-v0110) | Resource Quotas & Multi-tenant | planned |
| [`v0.1.11`](#roadmap-v0111) | Op-log Compaction & Snapshots | planned |
| [`v0.1.12`](#roadmap-v0112) | Operability Tools | planned |
| [`v0.1.13`](#roadmap-v0113) | Built-in Dashboard | planned |
| [`v0.1.14`](#roadmap-v0114) | TUI & Advanced CRDTs | planned |
| [`v0.1.15`](#roadmap-v0115) | WIT & Component Model | planned |
| [`v0.2.0-rc.1`](#roadmap-v020-rc1) | Release Candidate hardening | planned |
| [`v0.2.0`](#roadmap-v020) | **Stable - production-ready, any criticality** | final goal |

> **Legend**: released = published milestone; implemented = code present, see release criteria below; planned = future work; final goal = end of the cycle.

---

<span id="roadmap-v010"></span>

## v0.1.0 - First production-ready

`v0.1.0` established the first stable Numax release for non-critical workloads,
with documentation, distribution and configuration as the starting point for
the `0.1.x` cycle.

📄 Full details in the [`v0.1.0` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.0).

---

<span id="roadmap-v011"></span>

## v0.1.1 - Architectural Cleanup & Versioning 🧹

`v0.1.1` paid down the architectural debt inherited from `v0.1.0` and made
version boundaries explicit, so clusters fail safely instead of mixing
incompatible nodes.

The monolithic `sync_manager.rs` was split into a proper `sync_manager/` module
with an `OpApplier` trait per CRDT family, under a strict behavior-preserving
constraint. On top of that cleaner base, the release introduced **wire
protocol versioning** (explicit `protocol_version` in `Hello`, documented
compatibility matrix, typed `WireError` frames with per-error retry semantics)
and **schema persistence versioning** (magic number + version on every sled
table, generic N → N+1 migration registry, and the new `nx migrate` CLI for
offline upgrades from a `v0.1.0` datastore).

Net result: `sync_manager.rs` is no longer one giant file, and a mixed
`0.1.1`/`0.1.0` cluster refuses the connection with a clear versioned error
instead of crashing.

📄 Full details in the [`v0.1.1` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.1).

---

<span id="roadmap-v012"></span>

## v0.1.2 - Performance & Profiling 📊

`v0.1.2` made performance observation automatic and silent regressions
impossible to merge.

The runtime now profiles itself: `tokio-console` for live task visibility,
feature-gated CPU flamegraphs (`pprof-rs`) and load-phase heap profiles
(`dhat`) produced as Ubuntu CI artifacts, and per-WASM-module execution
metrics covering duration, outcomes, compilation cache and linear-memory
usage. On top of that, load benchmarks now emit a structured JSON report and
CI compares every PR against a baseline committed under
`crates/*/reports/baselines/`, failing automatically on p99 latency,
throughput or RSS regressions.

Net result: flamegraphs and heap profiles are one click away on every CI run,
each module reports its own cost through Prometheus, and a PR that pushes
sync p99, throughput or RSS past the configured budget is blocked
automatically with the regression details.

📄 Full details in the [`v0.1.2` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.2).

---

<span id="roadmap-v013"></span>

## v0.1.3 - Supply Chain & Fuzzing

`v0.1.3` hardened the boundaries where Numax meets untrusted input and made
release artifacts independently verifiable.

The supply chain is now checked continuously through `cargo-deny`, a daily
`cargo-audit`, SHA-pinned GitHub Actions and minimal workflow permissions.
Every release publishes validated, target-specific CycloneDX SBOMs together
with checksums signed through Sigstore Cosign. On the runtime side, four
`cargo-fuzz` targets exercise the production wire decoder and framing reader,
property tests cover the merge laws of LWW-Map, ORSet and RGA, and the binary
wire encoding is protected by bounded allocation limits and golden hashes.

Net result: dependencies and release artifacts can be audited without blind
trust, malformed wire input is exercised automatically, and an invalid
persisted CRDT record or rejected storage write cannot silently leave Numax in
a partially updated state.

📄 Full details in the [`v0.1.3` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.3).

---

<span id="roadmap-v014"></span>

## v0.1.4 - Management API 🔌

`v0.1.4` brings Numax back to shipping a major runtime capability: a node can
now be operated programmatically, without ever invoking the CLI.

The release introduces `nx serve`, a daemon that starts a node without a WASM
module and stays alive until a shutdown signal, and an authenticated REST API
(default `127.0.0.1:9102`) served by the new `nx-api` crate. Every endpoint,
including the health and readiness probes, requires a bearer token, binds to
loopback unless an external bind is explicitly opted into, and follows a
contract-first OpenAPI 3.1 spec validated in CI. The v1 surface registers,
inspects, runs and deletes modules and exposes read-only peer, datastore and
probe operations, all with a stable JSON error envelope, cursor pagination,
binary-safe keys, and bounded bodies, timeouts and concurrency. Underneath,
the new `RuntimeIntrospection` and `RuntimeManagement` interfaces in `nx-core`
become the single source of truth for the CLI, the REST API and, later, the
dashboard and TUI, backed by a persistent local module registry and
cancellable one-shot guest execution via Wasmtime epoch interruption.

Net result: after starting the daemon, a Numax node can be managed exclusively
through the authenticated REST API — the documented `curl` automation example
registers, inspects and runs a module, then verifies readiness, without a
single further CLI command.

📄 Full details in the [`v0.1.4` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.4).

---

<span id="roadmap-v015"></span>

## v0.1.5 - Peer Discovery: Foundations 🌐

Introduces the foundations for dynamic peer discovery, allowing Numax nodes to discover potential 
peers at runtime instead of relying exclusively on a statically configured cluster topology.

The release adds a pluggable discovery system with support for static configuration, mDNS for local networks, 
bootstrap gossip, DNS-SRV records, and file-based discovery with automatic change detection. Discovered peers are managed as bounded candidates and integrated into the node lifecycle, 
while peer discovery remains deliberately separated from authentication and authorization: discovering a node does not automatically make it a trusted cluster member.

📄 Full details in the [v0.1.5 release notes](https://github.com/GianIac/numax/releases/tag/v0.1.5).

---

<span id="roadmap-v016"></span>

## v0.1.6 - Peer Discovery: SWIM & Gossip K-fanout 🕸

`v0.1.6` takes discovery beyond finding addresses: Numax now tracks dynamic
membership and failures through SWIM/Lifeguard, and spreads CRDT operations
through bounded K-fanout gossip with adaptive pacing and rotating recovery
contacts.

The release connects membership to durable replication: atomic local writes
and flush-confirmed success, per-origin sequencing and replay deduplication,
and bounded anti-entropy with versioned state transfer when retained history
is insufficient. Runtime peer registration and separate views of candidates,
connections, membership and recovery make these boundaries observable.

Net result: nodes can discover, monitor and reconnect to peers, then repair
missed state within an explicit recovery contract rather than treating a live
connection as proof of convergence. Deterministic replay, restart and
packet-loss scenarios cover the new paths; larger-scale performance work
remains tracked under `v0.1.11`.

📄 Full details in the [`v0.1.6` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.6).

---

<span id="roadmap-v017"></span>

## v0.1.7 - Reactive Module Model: Events ⚡

`v0.1.7` introduces long-running reactive modules that respond to events instead of relying on one-shot execution.

The release adds `nx run --reactive`, lifecycle hooks, and callbacks for remote CRDT operations, timers, peer connections and direct messages. 
Existing one-shot modules remain compatible.

The `reactive_dashboard` example shows a warehouse reacting to stock updates
from two shops and raising an alert when stock falls below a threshold.

📄 Full details in the [`v0.1.7` release notes](https://github.com/GianIac/numax/releases/tag/v0.1.7).

---

<span id="roadmap-v018"></span>

## v0.1.8 - Reactive Module Model: HTTP & Hot Reload 🔁

**Goal**: replace the code serving a local-first web app without restarting
the Numax node, reconnecting its peers or losing confirmed CRDT writes.
HTTP requests may be briefly unavailable during reload.

**HTTP serving**:
- [x] Add an `on_request(req) -> response` callback for reactive modules.
      The guest handles routing; the host enforces request and response size
      limits, bounded queues and execution timeouts.
- [x] Require an explicit `network.serve` grant from the operator. Bind to
      loopback by default; listening on an external interface requires opt-in.
      Serving application traffic does not grant access to node management.

**Hot reload**:
- [x] Add `nx reload` for one running reactive guest on a local node.
      The command identifies the target node and replacement WASM artifact
      explicitly. Only the operator can trigger it.
- [x] Validate the replacement before switching traffic. If compilation or
      export validation fails, report the error and keep the old guest serving.
      Before implementation, document what happens if the new guest's `init()`
      fails, including the fate of any writes it has already made.
- [x] Keep the node, datastore and peer transports running. A successful reload
      serves the new guest at the same address. CRDT state survives; guest
      memory and globals do not. Event notifications remain best-effort.
- [x] Dispatch each admitted HTTP request to at most one guest instance.
      Give in-flight requests a bounded time to finish and never replay them
      automatically. During the switch, new requests may receive `503` before
      guest execution.

**Demo**:
- [x] Document [`examples/collaborative_todo/`](https://github.com/GianIac/numax/tree/v0.1.8/examples/collaborative_todo)
      on three nodes. Create a todo through the web UI, see it appear on the
      other devices, then reload one node with a visibly different UI build.
      The same URL must serve the new build and still show the existing todos.

**Release criteria**:
- [x] During concurrent edits on a healthy three-node cluster, reload one guest.
      Verify that the reload caused no peer disconnect or new handshake, and
      that every node contains all confirmed todo creations after convergence.
- [x] Attempt to reload an invalid artifact: the command fails and the old build
      still answers. Then load a valid artifact: the new build answers at the
      same address. Verify that a request spanning the switch is not run twice.
- [x] For the demo, measure edit-to-visible latency on the other two devices,
      including UI refresh time. Target p95 below 500 ms on a documented LAN
      and workload; this is a demo target, not a guarantee for arbitrary networks.

---

<span id="roadmap-v019"></span>

## v0.1.9 - Capability-Based Security 🔒

**Goal**: the current "enabled/disabled" model is replaced by granular per-module capabilities.

**Per-module policy file**:
- [ ] `module.policy.toml` next to the `.wasm`
- [ ] Sections: `[capabilities]`, `[quotas]`
- [ ] Granular capabilities for keyspace, CRDT family, network, time, random

**Example**:
```toml
[capabilities]
db.read = ["inventory:*", "settings:*"]
db.write = ["inventory:*"]
crdt.gcounter = ["visits:*"]
crdt.rga = []
net.peers = false
network.serve = true
random = true
time = true
```

- [ ] Policy **signed** with the same key as the cert (anti-tampering)
- [ ] **Deny-by-default**: capability not listed = denied
- [ ] Enforcement at the host-call level
- [ ] Audit log of host calls (optional, opt-in)

**CLI/API**:
- [ ] `nx policy validate <policy.toml>`
- [ ] `nx policy diff <old> <new>`

**Closing criterion**:
> A module without a policy does not start. A module with a minimal policy cannot access keys outside its namespace. Dedicated security tests.

---

<span id="roadmap-v0110"></span>

## v0.1.10 - Resource Quotas & Multi-tenant 📦

**Goal**: numax becomes **multi-tenant safe**: multiple modules on the same node, isolated, with resource quotas.

> **Schema**: if persisted keys change, bump the schema and add a migration fixture.

**Resource quotas**:
- [ ] `cpu_ms_per_run` - max CPU time per invocation
- [ ] `memory_max_mb` - max module memory
- [ ] `ops_per_sec` - CRDT op rate limit
- [ ] `bytes_written_per_sec` - sled write rate limit
- [ ] Enforcement with module interruption + log + metric
- [ ] Quota usage metrics in Prometheus

**Multi-module per node**:
- [ ] Internal module supervisor
- [ ] `nx run <mod1> <mod2> ...` or config file with module list
- [ ] Op routing based on key prefix per module
- [ ] Keyspace isolation (ties in with capabilities)
- [ ] A module crash does not bring the node down

**Closing criterion**:
> 10 modules on the same node, each with different quotas, none can affect the others. "Malicious module" test attempting to exhaust resources → contained correctly.

---

<span id="roadmap-v0111"></span>

## v0.1.11 - Op-log Compaction & Snapshots 🗜

**Goal**: the op-log does not grow indefinitely. Backup and restore exist.

> **Schema**: if compaction changes persisted data, bump the schema and add a migration fixture.

**Op-log compaction**:
- [ ] Periodic CRDT state snapshot
- [ ] Op-log truncation up to the snapshot point
- [ ] Persisted dedup-set consistent with truncation
- [ ] Differentiated approach per CRDT family (some support causal compaction, others require full snapshot)
- [ ] `docs/design/compaction.md`

**Snapshot/Restore**:
- [ ] `nx snapshot create` - atomic datastore snapshot
- [ ] `nx snapshot list`
- [ ] `nx snapshot restore <id>`
- [ ] Exportable snapshot (single file, portable across nodes)
- [ ] Test: new node joining using a peer's snapshot

**Storage**:
- [ ] `KvBackend` abstraction to decouple from sled (preparation for a possible switch to redb/fjall)

**Scalability and performance**:
- [ ] Diagnose the stalls and performance limits encountered in earlier 100-node experiments, including macOS preflights; distinguish storage, replicated application, networking and scheduling bottlenecks
- [ ] Implement measured bottleneck fixes while preserving flush-confirmed acceptance, recovery guarantees, bounded queues and detector behavior; a storage-backend change is not an assumed solution
- [ ] Repeat 100-node preflight and nominal one-hour scenarios on Linux and macOS with declared workloads and comparable baselines, tracking throughput, latency, resource use and false failure declarations

**Closing criterion**:
> A cluster operating for 7 days with active compaction keeps the op-log within a configured budget. Restore from snapshot in < 60s for a 10GB datastore.

---

<span id="roadmap-v0112"></span>

## v0.1.12 - Operability Tools 🛠

**Goal**: when something goes wrong, you need the tools to figure it out.

**Replay & diff**:
- [ ] `nx replay <op-log> <new-datastore>` - applies an exported op-log to an empty datastore
- [ ] `nx diff <datastore-a> <datastore-b>` - compares two datastores and shows divergences
- [ ] `nx inspect <key>` - structured CRDT dump for a key

**Optional determinism**:
- [ ] `--deterministic` mode that disables uncontrolled random/time
- [ ] Replay perfectly reproducible in deterministic mode
- [ ] Document `docs/design/determinism.md`

**Opt-in telemetry**:
- [ ] **Active** opt-in, default **off**
- [ ] Collected data: version, OS, arch, average peer count, CRDT families used
- [ ] Explicit document on what is collected and why
- [ ] Self-hosted collection endpoint

**Closing criterion**:
> A real divergence case (even simulated) is diagnosed in < 15 minutes using only the official tools.

---

<span id="roadmap-v0113"></span>

## v0.1.13 - Built-in Dashboard 🎨

**Goal**: a native, lightweight web dashboard, focused on the 6 views that matter.

**Stack**:
- [ ] Server-side rendering + HTMX + SSE (no React/Vue/heavy bundles)
- [ ] Theme using a free design system (Pico.css or Tailwind+DaisyUI)
- [ ] **Compile-time feature flag** `--features dashboard` (base binary stays small)

**The 6 views**:
- [ ] **Cluster view**: nodes, status (alive/suspect/dead), RTT latency, topology
- [ ] **CRDT explorer**: list of keys, CRDT family, current value, last modification, author
- [ ] **Op flow**: live stream of incoming/outgoing ops (filterable by key/peer/family)
- [ ] **Convergence health**: per-node vector clock, highlights lag and suspected divergences
- [ ] **Throughput/latency**: ops/sec, p50/p95/p99, error rate
- [ ] **Module info**: active modules, host call counts, consumed quotas

**Security**:
- [ ] Served on a separate port (default `127.0.0.1:9101`)
- [ ] Default bind to `127.0.0.1`
- [ ] Basic auth + token (never open without)
- [ ] Read-only by default; mutations require an elevated token

**Reuse**:
- [ ] The dashboard is a consumer of the **same** `RuntimeIntrospection` as the Management API

**Closing criterion**:
> The "convergence health view" diagnoses a simulated divergence in 1 click. Screenshots ready for the public launch.

---

<span id="roadmap-v0114"></span>

## v0.1.14 - TUI & Advanced CRDTs 🖥

**Goal**: those who live in SSH have their version. Those who need collaborative text editing have it too.

> **Schema**: give new CRDT tables independent versions and migration fixtures.

**TUI `nx top`**:
- [ ] Implemented with `ratatui`
- [ ] Reuses the Management API `/api/v1` (same 6 views as the dashboard)
- [ ] Local connection (default) or remote with token
- [ ] Hotkeys k9s/lazygit-style

**Advanced CRDTs (integration, not reimplementation)**:
- [ ] Evaluation and integration of **Yrs** (Rust port of Yjs) as an optional backend for efficient text sequences
- [ ] Evaluation of **Automerge** for nested JSON CRDT
- [ ] Document `docs/design/advanced-crdts.md` with tradeoffs
- [ ] Example `examples/collaborative_editor/` - replicated text editor

**User-defined CRDT** (kick-off, not completion):
- [ ] Document `docs/design/user-defined-crdts.md` with interface proposal
- [ ] Prototype behind an experimental feature flag
- [ ] Required mathematical guarantees documented (commutativity, associativity, idempotency)

**Closing criterion**:
> `nx top` is usable for production debugging via SSH. Working collaborative editor demo with Yrs.

---

<span id="roadmap-v0115"></span>

## v0.1.15 - WIT & Component Model 🧩

**Goal**: the host API ABI becomes **standard, stable, multi-language** via the WebAssembly Component Model.

**Gradualist approach**:
- [ ] **Step 1**: write the `.wit` describing the current Host API (specification only, no migration)
- [ ] **Step 2**: automatically generate the guest SDK bindings from `.wit` with `wit-bindgen`
- [ ] **Step 3**: port the runtime to `wasmtime::component::Linker` behind feature flag `--features components`
- [ ] **Step 4**: legacy ABI maintained in parallel, deprecated in `0.3.0`

**WASI Preview 2**:
- [ ] Optional evaluation and integration (capability-based filesystem/clock/random/sockets)
- [ ] Naturally ties in with the capability-based security from `0.1.9`

**Multi-language**:
- [ ] Guest example in **Go** (TinyGo)
- [ ] Guest example in **JavaScript** (ComponentizeJS)
- [ ] Guest example in **Python** (componentize-py)

**Closing criterion**:
> The same `.wit` is used by the Rust SDK, by a Go guest, by a JS guest, and they all converge on the same shared CRDT.

---

<span id="roadmap-v020-rc1"></span>

## v0.2.0-rc.1 - Release Candidate Hardening

**Goal**: everything built in `0.1.0`–`0.1.15` is put under stress, integrated, documented and finished.

**Integrated hardening**:
- [ ] Combined stress test: discovery + capability + quotas + compaction + reload under load
- [ ] Extended chaos test: unstable network, restart loop, malicious module, partition recovery
- [ ] 7-day soak test on a real cluster (not simulated)
- [ ] Internal security audit completed

**Final documentation**:
- [ ] Migration guide `0.1.x → 0.2.0`
- [ ] Updated production deployment guide
- [ ] All design docs revised and linked from the docs site

**RC criteria**:
- [ ] `cargo test --workspace` passes
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` passes
- [ ] 24h fuzzing green on all targets
- [ ] Regression gate green
- [ ] All tutorials verified end-to-end

---

<span id="roadmap-v020"></span>

## v0.2.0 - Stable

**Final goal**: distributed runtime **production-ready for any criticality**.

**Public runtime API evolution**:
- [ ] Introduce opt-in guest allocator instrumentation for exact allocated/freed bytes together with a `#[non_exhaustive]` `HostState`, a supported constructor/builder, and `0.1.x` migration guidance

**Final release criteria**:
- [ ] All `0.1.0`–`0.1.15` releases closed
- [ ] Complete and reviewed documentation
- [ ] `0.3.x` roadmap opened as RFC

---

## Beyond `v0.2.0` - candidate directions for `0.3.x`

> Nothing promised. These are **candidate themes** that may enter `0.3.x` or later, based on feedback and priorities.

- **NAT traversal and WAN gossip** (STUN, relay, possibly libp2p)
- **OSS-Fuzz integration**, once Numax has enough adoption to meet upstream eligibility requirements
- **User-defined CRDTs** complete and production-ready
- **Legacy ABI deprecated**: Component Model only
- **Federated clusters**: clusters of clusters, with cross-cluster replication policies
- **Pluggable storage backends**: redb, fjall, custom
- **GPU/ML guests**: WASI-NN integration
- **Edge orchestration**: optional integration with existing edge runtimes
- **Infrastructure as Code**: evaluate a Terraform provider or Ansible integration.
- **Cross-platform profiling CI**: extend the canonical Ubuntu/Linux CPU profile to scheduled macOS and Windows artifacts, keeping results separated by OS.
- **Tiny embedded runtimes**: evaluate interpreter-based WASM engines such as `wasmi` or WAMR for Cortex-M / RISC-V devices with RAM measured in kilobytes. Wasmtime is the right native engine for the current runtime, but it is not a microcontroller-class target.

---

## How to contribute to the roadmap

1. **Open an issue** with the `roadmap-proposal` label if you want to discuss before writing code or a document.
2. **Open a PR against this roadmap page** if you want to propose directly:
   - a new item in a future version,
   - moving an item between versions,
   - a new intermediate version,
   - a change to a closing criterion.
3. **Roadmap PRs are treated as code PRs**: review, discussion, merge.

---

*Last revision*: `2026-12-10`
