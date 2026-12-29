---
title: Reactive guest hot reload
description: Local operator control, guest replacement, and failure semantics for nx reload.
---

Replace one running reactive guest without restarting its node, reopening
its datastore, rebinding application HTTP, or reconnecting its peers. A new
instance has fresh Wasm memory and globals. Confirmed CRDT writes survive.
Event notifications remain best-effort.

## Local operator control

The node opts into reload by naming a local endpoint. The operator names
that endpoint and a replacement artifact on every invocation:

```sh
nx run --serve-http --reload-socket /path/to/private/node.sock app.wasm
nx reload --socket /path/to/private/node.sock replacement.wasm
```

The same control applies to `nx run --reactive` without application HTTP.
It is not available for one-shot runs. Without `--reload-socket`, the node
exposes no reload endpoint. There is no TCP fallback. See the
[CLI examples](../../reference/cli/#nx-reload) for both transports.
The security boundary is the OS account and privileged administrators,
not individual people sharing the same account. Neither application HTTP
nor the management HTTP API grants reload authority.

### Linux and macOS

The socket lives in a private directory owned by the node's OS user, with
owner-only access. Use a canonical directory path with no symlink components.
Ancestors must belong to root or the node's OS user; a group- or world-writable
ancestor must have the sticky bit. The socket mode is `0600`, and both sides
verify the other process's Unix user ID. The node does not remove an existing
socket to claim its name. On shutdown it cleans up only the socket
created by this process. An existing path after an unclean exit requires
operator action.

### Windows

Use `\\.\pipe\<name>` with a single name of 1–246 ASCII letters, digits,
hyphens, underscores or dots (except `.` and `..`). The server requests
the first instance so it cannot take over an occupied name and rejects
remote clients. A protected access control list grants access only to the
node user's SID. The client checks the pipe owner before sending the artifact.
Windows releases the pipe name when the last handle closes.

### Shared protocol

The CLI reads and sends the artifact bytes; the node never opens a path
supplied by a client. Limit both client and server to 16 MiB per artifact
and reject an oversized length before allocating from it. Bound socket reads
and writes, compilation, startup, and the switch with explicit deadlines.
Allow one reload at a time; report busy instead of queueing another artifact.
Reject incomplete uploads without starting a reload. Once accepted, a reload
does not depend on the client remaining connected. Losing the reply leaves
the outcome unknown to the client; it must not retry automatically.

## Switching instances

1. **Prepare while serving.** Compile and statically validate export
   signatures for the node's existing reactive mode, including the HTTP ABI
   when serving. Compilation or static export validation failure keeps the
   old guest serving without closing admission. Do not invoke Wasm start
   functions or callback descriptors in this phase.
2. **Pause admission and drain.** Stop dispatching new callbacks to the old
   worker. Let its active callback finish within a bounded budget without
   resetting its deadline. Return `503` for new HTTP requests and for
   admitted requests not yet dispatched, if the transport can still send
   a reply. Never move those requests to the new queue. Keep any completed
   response charged to the listener budget until its buffers are released.
   If the old worker cannot be paused safely, fail the reload rather than
   running the replacement concurrently; a trapped or timed-out guest
   retains the normal callback failure semantics.
3. **Initialize the replacement.** Instantiate a fresh store, resolve
   callback descriptors, and run `init()` under a startup deadline. Treat
   instantiation and descriptor calls as potentially effectful just like
   `init()`. Do not activate replacement subscriptions or timers until
   startup succeeds. Keep the old instance paused and usable; do not call
   its `shutdown()` yet.
4. **Publish once.** After successful startup, retire the paused guest within
   a fixed budget, then publish the new guest for requests and events.
   Preserve the node identity, datastore, sync manager, peer transports,
   application listener and listener-wide resource limits. CRDT state
   survives, but the replacement starts with its own memory and globals.
   An old worker's stop, failure or drop must not close the new worker's
   subscriptions. Event notifications remain best-effort: events lost at
   the switch are not replayed. Do not start the old `shutdown()` while a new
   callback can run; bound finalization before reopening admission. A finalization
   failure is a warning on a successful replacement, not a reason
   to restart the old guest or repeat the command.

A request is dispatched to **at most one** instance. A callback that started
can have effects even if the client receives no response. The HTTP adapter
never retries it. A final success reply means the replacement is active and
can accept work, not that it replicated any particular write to other nodes.

## Failed startup and node shutdown

If instantiation, descriptor resolution, or `init()` fails or times out,
drop the replacement and reopen admission to the old guest. The failed
candidate receives no `shutdown()` callback. Report the failed phase and
that **there is no rollback of guest effects**: already confirmed writes
remain committed and eligible for normal replication. Other effects already
performed, such as a message sent by a host call, are not undone either.
Do not claim that restoring the old guest restores the previous datastore.

An ordinary guest KV operation submitted before cancellation can still
complete after its guest stops. It keeps the runtime's KV slot until it
returns, so later `db_*` calls cannot overtake it. This does not prevent a
replacement from serving requests that need no KV access. A timeout in the
old `shutdown()` is reported as a warning, not a replay or a rollback.

Node shutdown takes precedence. Stop accepting reloads, cancel preparation
or startup before publication, and do not reopen admission on a shutting-down
node. Once the replacement is published it is the active guest for normal
shutdown. Bound finalization and clean up both guest generations and the
control socket without restarting node services. A compilation already
running off the async executor may finish, but must not install a guest.
Before the final datastore flush, the runtime drains guest KV work and closes
KV admission. If the shutdown deadline expires first, shutdown reports a
timeout; it does not claim that the write or final flush completed. The
deadline bounds the wait, not the lifetime of blocking OS I/O.
