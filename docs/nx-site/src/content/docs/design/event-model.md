---
title: Event Model
description: Reactive Wasm lifecycle 
---

In Numax a WebAssembly guest can stay active and react to local application
of remote CRDT operations, timer ticks, data peer transitions, and direct guest
messages. Reactive execution is opt-in. The default CLI and management run
paths remain one-shot: they invoke `run()` or `_start` and release the instance.

## Module lifecycle

```sh
nx run --reactive module.wasm
```

The CLI starts one reactive instance in the foreground. Stop it with Ctrl-C.
Sync is not required for lifecycle hooks or timers. Registering a module or
restarting the node does not start a reactive instance, and the management runs
endpoint does not start one.

To serve [application HTTP](../http-serving/), use
`nx run --serve-http module.wasm`. This opts into both reactive execution and
HTTP serving. Exporting `on_request` alone does not open a listener.

1. **Start.** Export both `init: () -> ()` and `shutdown: () -> ()`. The host
   validates their signatures and resolves optional callback registrations
   before calling `init()` once. Invalid exports fail startup; there is no
   fallback to `run()` or `_start`. A five-second startup budget includes
   waiting for the single compiler slot per process, compilation, instantiation,
   registration and `init()`. Compilation runs off the async executor. A
   compilation already in progress may finish after cancellation, holding
   its slot until it exits, but cannot start an instance afterward.
2. **Dispatch.** After `init()` succeeds, the host activates subscriptions
   and starts the optional timer. Callbacks run serially in the same Wasmtime
   store, preserving guest memory and globals between calls. No callback runs
   if none is registered.
3. **Stop.** A stop during incomplete startup does not call `shutdown()`.
   After readiness, graceful shutdown closes subscriptions, lets the active
   callback finish within the guest shutdown budget, and discards queued events.
   If the instance is still usable, the host calls `shutdown()` once. The guest
   stage, including any active callback, gets at most half the node shutdown
   timeout. A guest failure does not by itself prevent node cleanup and the
   final datastore flush. Forced termination does not guarantee either the
   guest hook or the flush.

## Remote operation events

Register one exact UTF-8 CRDT key with `nx_sdk::on_remote_op!(KEY, handler)`.
The handler takes `(&str, nx_sdk::events::RemoteOpKind)`. There is no prefix
or wildcard subscription. The host validates and copies the key at startup
(up to 8,192 bytes; the `__nx/` prefix is reserved). The raw callback takes
only the operation-kind ID; the SDK supplies the registered key to the handler.
See the [remote operation ABI](../../reference/host-api/#remote-operation-callback)
for the paired exports and stable IDs.

The host enqueues a notification only when a **new remote operation is
accepted**, the local storage commit succeeds, and the updated CRDT state is
visible to readers. Guest code does not execute in the replication apply path.
This is not a value-change notification: a newly accepted LWW write can trigger
it even when a newer value wins. Local writes, rejected duplicates, failed
commits, and baseline installation do not trigger it. Recovery that applies
individual new remote operations follows the same contract as live replication.

The callback carries no value or snapshot. A guest read sees the current
local state, which may already include later operations. Notifications
accepted before subscription or lost during execution are not replayed.

## Timers and peer transitions

| Rust SDK registration | Contract |
| --- | --- |
| `nx_sdk::on_tick!(period_ms, handler)` | Period from 10 to 86,400,000 ms. The handler takes a `u64`: monotonic milliseconds elapsed since the timer started at readiness. The first tick is due after one full period. Missed periods coalesce into one tick without shifting the original cadence. |
| `nx_sdk::on_peer_connected!(handler)` | Reports the first admitted data link for a peer's handshake identity. The handler receives the peer ID as `&str`. |
| `nx_sdk::on_peer_disconnected!(handler)` | Reports the loss of the last data link for that identity. The handler receives the peer ID as `&str`. |

Peer callbacks describe data transport, not discovery or SWIM membership.
Subscribing does not emit a snapshot of already-connected peers. Use
`nx_sdk::net::peers()` to query current connections separately.

## Direct guest messages

`nx_sdk::net::send_to(peer_id, topic, payload)` targets one currently connected
peer identity. The receiver registers one exact UTF-8 topic with
`nx_sdk::on_message!(TOPIC, handler)`; the handler takes `(&str, &[u8])`.
Topics are 1 to 128 bytes and payloads are opaque bytes, from empty to 16 KiB.
See the [network ABI](../../reference/host-api/#reactive-timer-and-network-abi)
for the raw exports, callback memory rules, and send errors.

These are one-hop messages on [wire protocol 10](../wire-versioning/), separate
from CRDT replication. The data reader admits a matching message to the
subscription active at ingress, without using the replication queue. A successful
send means a frame was admitted to the local 64-slot outbox, not that the
transport wrote it or the guest received it. A frame queued for a lost link
is not redirected to its replacement. Receiver congestion, no matching
subscription, shutdown, or a crash can lose a message. There is no forwarding,
delivery acknowledgement, automatic retry, durable storage, or replay.

## Delivery and failure

- Remote operations have a 64-entry FIFO. Peer transitions and incoming
  messages share a separate 64-entry FIFO. A full queue drops the incoming
  notification rather than blocking its producer and increments
  `numax_remote_event_drops_total`.
- FIFO order applies within each queue. There is no ordering guarantee across
  queues, timer ticks, or nodes. Events are **best-effort**, not a durable log
  of work. For example, a crash between commit and dispatch can lose the
  notification without rolling back the CRDT update.
- Each event callback has a one-second cooperative execution budget. A trap
  or timeout closes the instance's subscriptions, stops the instance, and
  logs the module ID and callback name. It does not stop the node, roll back
  replication, retry the callback, or restart the guest.

## Example: inventory reorder alert

![North and South each sell four units. Numax updates the warehouse stock from 10 to 6 to 2, then the warehouse guest reads the local stock and raises a reorder alert below five units.](/numax/diagrams/reference/inventory-reorder.svg)

In the [three-node inventory demo](https://github.com/GianIac/numax/blob/v0.1.7/examples/reactive_dashboard/README.md),
two shops replicate stock changes to the warehouse. The warehouse's reactive
guest reads the local PNCounter after each notification and opens or clears a
reorder alert as stock crosses the threshold. Neither shop calls the guest,
and no HTTP server is involved. The alert is advisory and tracked in memory;
the example does not place orders or reconstruct alerts from missed callbacks.
