# Event Model RFC (draft)

Numax modules currently run once: the runtime creates a WASM instance,
calls `run()` (or `_start`) and releases the instance. This RFC proposes
an opt-in reactive mode. The runtime keeps the instance alive and calls
the guest when an event occurs, so the module can retain in-memory state
between callbacks.

The first milestone is a module that reacts to a CRDT operation received
from another node. The event reports a locally accepted operation; it is
not a durable record of work the guest must perform.

## Scope

- module lifecycle, `on_remote_op`, a Rust SDK helper and a documented two-node example.
- periodic ticks and peer events, once their semantics are agreed.
- `on_message` -> Topic messaging needs a send API, routing and its own delivery contract. The first milestone does not require a new wire message.

## Module lifecycle

Reactive execution is explicit. Registering a module does not start it, and a node restart does not restart it automatically. 
The existing `run()` and `_start` paths keep their one-shot behavior.

A node runs at most one reactive instance per module ID. The host calls
`init()` once and dispatches events only after it succeeds. Events
accepted before the module is ready are not replayed. Each instance
handles one callback at a time; the guest does not need to handle
concurrent callbacks to the same instance.

On graceful stop, the host stops accepting new events for the module,
gives the in-flight callback a bounded time to finish and discards queued
events. If the instance is still usable, the host calls `shutdown()`
once, within the shutdown deadline and before the node's final datastore
flush. A crash or forced termination does not guarantee a `shutdown()`
call.

## Remote operation events

`on_remote_op(key, op_kind)` reports a newly accepted remote CRDT
operation. The host enqueues the notification only after the local
storage commit succeeds and the updated CRDT state is visible to
readers. Guest code does not run inside the replication apply path.

The proposed contract is **operation accepted**, not **value changed**.
For example, a remote LWW write that loses to a newer value can still
produce an event if the node accepts it as a new operation. Local writes,
duplicates rejected by replication and baseline installation do not
produce events. Recovery that applies individual new operations follows
the same rules as live replication.

The callback receives a key and an operation kind, not a snapshot of the value. 
A guest that reads the key sees the current local state, which may already include later operations.

## Delivery and failure

Delivery is best-effort. While an instance is running, the host dispatches
events in the order they enter that instance's queue. Numax does not
guarantee the same event order across nodes or across restarts.

Each instance has a bounded queue. If the queue is full, the host drops
the incoming event and records the drop in a metric. A slow guest must
not block replication or delay callbacks in other instances. A crash
between the storage commit and callback execution may lose the
notification without losing the CRDT update.

If a callback traps or exceeds its execution deadline, the host stops
that instance and reports the failure with the module ID and callback
name. It does not roll back the committed CRDT operation, retry the
callback or restart the module automatically.

## Guest API and open decisions

The callback names and arguments in this RFC describe behavior, not WASM
signatures. The SDK macro `nx_sdk::on_remote_op!` should wrap the guest
contract rather than define it. Before publishing that contract, settle
the following:

| Decision | Proposed default |
|---|---|
| Start and stop | Ship one documented operator path first. Do not require both CLI and REST support in this release. |
| Subscription | Opt in to remote operation events. Settle exact-key versus prefix filters and how the host receives them. |
| Guest ABI | Reuse existing host/guest conventions where possible. Specify key encoding, operation-kind IDs and ownership of callback arguments. |
| Runtime limits | Set and document queue capacity and execution deadlines. Do not expose per-module tuning until there is a concrete need. |
| Timer events | Do not replay missed ticks. Define what `ms` represents before publishing `on_tick(ms)`. |
| Peer events | Choose one source of truth: transport connections or SWIM membership. A closed connection is not the same as a node leaving the cluster. |

## Closing criterion

`examples/reactive_dashboard/` documents how to run two nodes. Node A
writes a CRDT operation; node B applies it and the reactive guest reads
the committed state and reports it. The example does not need an HTTP
server.

Automated coverage verifies that a duplicate or failed commit produces
no callback, a saturated queue does not stop replication, a callback
timeout stops the guest without stopping the node, and an existing
one-shot module still runs unchanged.
