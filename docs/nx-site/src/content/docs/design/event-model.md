---
title: Event Model 
description: Event Model documentation
---

# Event Model RFC (draft)

By default the runtime creates a WASM instance, calls `run()` (or
`_start`) and releases the instance. The 0.1.7 development branch also
implements the opt-in lifecycle, remote operation subscriptions, timers,
transport peer notifications and direct guest messages.

The first milestone is a module that reacts to a CRDT operation received
from another node. The event reports a locally accepted operation; it is
not a durable record of work the guest must perform.

## Scope

- module lifecycle, `on_remote_op`, a Rust SDK helper and a documented two-node example.
- periodic ticks and admitted data transport transitions.
- explicit one-hop topic messages on protocol 10, independent of CRDT replication.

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

Startup has a five-second deadline including compiler admission, compilation,
instantiation and `init`. Reactive compilation runs off the async executor,
with one compiler slot per process. Native compilation already in progress
can finish after cancellation; it retains the slot until it exits and cannot
start an instance. A stop during incomplete initialization discards the instance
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
remote operations in FIFO order. Peer notifications and messages share a separate
64-entry FIFO. The data reader admits a message directly to the subscription
active at ingress, without using the replication queue. A full guest FIFO drops
the incoming notification and increments `numax_remote_event_drops_total`.
There is no ordering guarantee between queues, timer ticks or nodes.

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

## Guest API

Use `nx_sdk::on_remote_op!(KEY, handler)` with a constant UTF-8 string and
a handler taking `(&str, nx_sdk::events::RemoteOpKind)`. The SDK supplies the
registered key; the host never writes into guest memory for delivery. See the
[guest export ABI](../../reference/host-api/#remote-operation-callback) for raw signatures.
Modules without optional callbacks remain lifecycle-only. Registration is
effective after successful initialization, with no catch-up on subscription.

| Decision | Implemented contract |
|---|---|
| Start and stop | Implemented via the foreground CLI lifecycle above. No new management endpoint. |
| Subscription | One exact key. Prefix or wildcard filters are not supported. |
| Guest ABI | Paired optional exports, a copied UTF-8 filter and stable operation IDs. |
| Runtime limits | Fixed queue capacity and execution budget as above; no per-module tuning. |
| Timer events | `nx_sdk::on_tick!(period_ms, handler)` takes a period of 10 to 86,400,000 ms. First tick after one full period. The argument is monotonic milliseconds since readiness. Missed periods coalesce into one tick, without moving the original cadence. No network required. |
| Peer events | `on_peer_connected!` and `on_peer_disconnected!` take a handler receiving `&str`. First admitted data link and last link lost per handshake identity. No connection snapshot on subscription. These are not SWIM join/leave notifications. |
| Direct messages | `nx_sdk::net::send_to(peer_id, topic, bytes)` targets one currently connected identity. `on_message!(TOPIC, handler)` subscribes to one exact UTF-8 topic (1..128 bytes); the handler receives `(&str, &[u8])`. Payloads are opaque, up to 16 KiB. |

A successful send admits one frame to the node's 64-slot outbox. It does not
confirm transport or guest delivery. If the link is lost, the frame is not
redirected to its replacement. Receiver congestion, no matching subscription,
shutdown or a crash can lose a message. There is no forwarding, replay, ACK,
automatic retry or durable storage. All callbacks share one store and execute serially.

## Closing criterion

`examples/reactive_dashboard/` documents how to run two nodes. Node A
writes a CRDT operation; node B applies it and the reactive guest reads
the committed state and reports it. The example does not need an HTTP
server.

Automated coverage verifies that a duplicate or failed commit produces
no callback, a saturated queue does not stop replication, a callback
timeout stops the guest without stopping the node, and an existing
one-shot module still runs unchanged.
