---
title: Event Model 
description: Event Model documentation
---

# Event Model RFC (draft)

By default the runtime creates a WASM instance, calls `run()` (or
`_start`) and releases the instance. The 0.1.7 development branch also
implements the opt-in lifecycle and the `on_remote_op` subscription below.
Timers, peer events and topic messaging are not implemented.

The first milestone is a module that reacts to a CRDT operation received
from another node. The event reports a locally accepted operation; it is
not a durable record of work the guest must perform.

## Scope

- module lifecycle, `on_remote_op`, a Rust SDK helper and a documented two-node example.
- periodic ticks and peer events, once their semantics are agreed.
- `on_message` -> Topic messaging needs a send API, routing and its own delivery contract. The first milestone does not require a new wire message.

## Module lifecycle

Run `nx run --reactive module.wasm` to start the module in the foreground;
press Ctrl-C to stop it. No sync configuration is required. Registration
and node restart do not start a reactive guest. Without `--reactive`,
`nx run` and the management runs endpoint keep their one-shot behavior.

Export both `init: () -> ()` and `shutdown: () -> ()`. The runtime checks
both signatures before invoking `init`; a missing or mistyped export fails
startup without falling back to `run` or `_start`. The same Wasmtime store,
memory and globals survive from `init` until `shutdown`. While idle the host
task waits for a lifecycle command, without polling or calling the guest.

Startup has a five-second cooperative deadline, including instantiation
and `init`. A stop during incomplete initialization discards the instance
without calling `shutdown`. Once ready, the guest gets at most half the
node shutdown timeout for `shutdown`; the remainder is reserved for node
cleanup. A trap or timeout is an error, but does not skip the final flush.
Forced termination does not guarantee a guest callback or a flush.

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

The contract is **operation accepted**, not **value changed**.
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

The first implementation supports one exact key per reactive instance and
a FIFO of 64 pending operation kinds. If the queue is full, the host drops
the incoming event and increments `numax_remote_event_drops_total`. A slow guest must
not block replication or delay callbacks in other instances. A crash
between the storage commit and callback execution may lose the
notification without losing the CRDT update.

If a callback traps or exceeds its one-second cooperative execution deadline, the host stops
that instance and reports the failure with the module ID and callback
name. It does not roll back the committed CRDT operation, retry the
callback or restart the module automatically.

## Guest API and open decisions

Use `nx_sdk::on_remote_op!(KEY, handler)` with a constant UTF-8 string and
a handler taking `(&str, nx_sdk::events::RemoteOpKind)`. The SDK supplies the
registered key; the host never writes into guest memory for delivery. See the
[guest export ABI](../../reference/host-api/#remote-operation-callback) for raw signatures.
Modules with neither callback export remain lifecycle-only. Registration is
effective after successful initialization, with no catch-up on subscription.

| Decision | Proposed default |
|---|---|
| Start and stop | Implemented via the foreground CLI lifecycle above. No new management endpoint. |
| Subscription | One exact key. Prefix or wildcard filters are not supported. |
| Guest ABI | Paired optional exports, a copied UTF-8 filter and stable operation IDs. |
| Runtime limits | Fixed queue capacity and execution budget as above; no per-module tuning. |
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
