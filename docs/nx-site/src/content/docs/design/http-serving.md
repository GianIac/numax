---
title: HTTP serving for reactive modules
description: Request routing, the Wasm callback ABI, resource limits and failure semantics for application HTTP traffic.
---

This page describes inbound HTTP for a reactive guest. The
[Management API](/numax/guides/management-api/) uses a separate listener.

## Serving an application

```sh
nx run --serve-http app.wasm
```

The CLI defaults to `127.0.0.1:8080`. Use `--http-listen` to change the
address and `--http-allow-non-loopback` to permit an external bind. See the
[CLI reference](../../reference/cli/#reactive-http) for examples and exposure risks.

`Runtime::start_http_guest` validates the module and returns a dispatcher after
`init()`. Only then does the CLI bind the socket and pass it to
`Application::serve_until`. A bind failure shuts the runtime down; it does not
undo writes made by `init()`. One shared adapter handles all accepted streams.
On shutdown the listener closes and socket tasks are cancelled and joined
before the runtime stops the guest. A client may lose its reply.

`--serve-http` is the operator's explicit `network.serve` grant and selects
reactive execution; a valid `on_request` export is required. The default bind address is
loopback. An external bind also requires explicit operator opt-in. Invalid
serving configuration fails startup without exposing a listener. Exporting
the callback alone does not open a socket. Without HTTP serving, startup and
reload ignore `on_request`: older reactive guests can use that name with a
different signature without having to export memory for HTTP.

The application listener has no management routes. Even `/api/v1/modules`
is an application path on this listener. The grant confers no authority to
manage the node or reload a guest. One-shot execution, management runs and
reactive guests without HTTP retain their [existing lifecycle](../event-model/).

The host validates the export before `init()` and admits requests only after
successful initialization. The listener belongs to the node, not to a Wasm
instance. A running listener without a ready guest returns `503`.

## Request and response

The initial profile is HTTP/1.1 with buffered bodies and one request per
connection (`Connection: close`). It excludes tunnels, `Expect`, protocol upgrades, trailers and streaming responses. 
The host rejects unsupported forms before dispatch. 
It never interprets guest bytes as a raw
HTTP status line or a complete HTTP message.

| Request field | Contract |
| --- | --- |
| Method | Case-sensitive HTTP token. The guest decides which methods a route accepts. |
| Target | Origin-form ASCII path and optional query, starting with `/`. No fragment, percent decoding, path normalization or query reordering. |
| Headers | Ordered list of lowercase names and byte values. Preserve repeated fields, including their relative order. Include the validated `host` field. |
| Body | Opaque bytes after transfer decoding. No implicit text, JSON or content decoding. An empty body has length zero. |

For `GET /todos/a%2Fb?tag=red&tag=blue`, the path is `/todos/a%2Fb` and
the raw query is `tag=red&tag=blue`. A missing query differs from an empty
query. The guest decides whether to decode a path segment.

A response contains a final status from `200` through `599`, an ordered
header list and a binary body. The guest supplies application errors such as
`404` or `405`. Two `set-cookie` fields remain two fields. The host suppresses
the body for `HEAD` and derives its length from the supplied representation.
Statuses `204`, `205` and `304` require an empty body. HTTP status rules take
precedence over `HEAD` when generating framing.

The host rejects ambiguous request framing and invalid field syntax. It
consumes framing and connection fields before dispatch, including fields
nominated by `Connection`. Guest responses must not set `content-length`,
`transfer-encoding`, `connection`, `keep-alive`, `proxy-connection`, `te`,
`trailer` or `upgrade`. Field names are nonempty HTTP tokens. Values allow
horizontal tab, visible ASCII, space and bytes `0x80` through `0xff`, never
CR, LF or NUL. The host validates the entire response before sending headers.

## Rust SDK

The SDK exposes a borrowed request and an owned response. The registration
macro adapts the handler to the Wasm ABI. It does not register individual
routes or start a server. This example omits the required lifecycle hooks.

```rust
use nx_sdk::http::{Request, Response};

fn handle_request(req: Request<'_>) -> Response {
    match (req.method(), req.path()) {
        ("GET", "/") => Response::html("<h1>Todos</h1>"),
        ("GET", "/health") => Response::text("OK"),
        _ => Response::not_found(),
    }
}

nx_sdk::on_request!(handle_request);
```

`req.query()` returns `Option<&str>` without the leading `?`. Header values
and `req.body()` borrow bytes from the request buffer. Keeping data beyond
the call requires an explicit copy. The wrapper uses `alloc` on `wasm32` and
does not depend on a host HTTP framework.

## Wasm ABI

The guest exports linear memory as `memory`. All pointers and capacities are
unsigned wasm32 byte offsets and lengths carried in `i32`. The host checks
lengths, arithmetic and memory ranges before copying. No host pointer crosses
the boundary.

| Direction | Signature | Meaning |
| --- | --- | --- |
| Guest export | `on_request(request_len: i32) -> ()` | Length of the complete encoded request, not just the body. |
| Host import | `nx.event_read(out_ptr: i32, capacity: i32) -> i32` | Copy the current request using the [callback read convention](../../reference/host-api/#reactive-timer-and-network-abi). |
| Host import | `nx.http_respond(ptr: i32, len: i32) -> i32` | Validate and copy one encoded response before the guest releases its buffer. |

`event_read` returns the byte count, `-2` for insufficient capacity or `-3`
for inaccessible memory or absent callback data. Reads do not consume the
request. Existing peer and message callbacks keep their own payload formats.

`host_capabilities` lists `http_respond` even when serving is disabled.
This indicates runtime support, not a `network.serve` grant.
`http_respond` is valid only inside `on_request`. It returns `0` on success
and `-3` outside that scope or on invalid input. A failed or second submission
inside the callback invalidates the entire response. A normal return requires
exactly one successful submission. Submission stages bytes; only a successful
callback return commits them to the HTTP adapter. A subsequent trap or timeout
discards the staged response. The host clears both buffers on every exit path.

### Binary layout, revision 1

Fields appear in the order below. Integers are unsigned little-endian. A
`bytes` field is a `u32` byte count followed by exactly that many bytes, with
no terminator or padding. The version belongs to this HTTP ABI, independently
of the peer protocol, storage schema and package version.

| Record | Fields in order |
| --- | --- |
| Request | `u8 version = 1`, `bytes method`, `bytes target`, `headers`, `bytes body` |
| Response | `u8 version = 1`, `u16 status`, `headers`, `bytes body` |
| Headers | `u16 count`, followed by `count` pairs of `bytes name`, `bytes value` |

Reject unknown revisions, truncated fields, excessive lengths or counts,
invalid HTTP values and trailing bytes. Check remaining input and limits before
allocating from any declared length. For example, status `200`, no fields and
the two body bytes `OK` encode as:

```text
01 c8 00 00 00 02 00 00 00 4f 4b
```

## Admission and execution

These defaults apply per application listener. Limits are inclusive. The
header budget sums `name length + value length + 4` per field, including
repeated fields. Count incoming fields before filtering. The parser also
needs a bounded raw head buffer, independent of the decoded field budget.

| Resource | Limit |
| --- | ---: |
| Method / request target | 32 bytes / 8 KiB |
| Header fields / header bytes, each direction | 100 / 16 KiB |
| Raw request head / chunk size line | 32 KiB / 1 KiB |
| Request body / response body | 1 MiB / 4 MiB |
| Open application connections | 128 |
| Waiting requests, including body reads | 64 |
| Host HTTP payload buffers across all requests and responses | 32 MiB |
| Active callbacks per guest, including events | 1 |
| Guest execution | 1 s |
| Request deadline from first byte, including queue time | 5 s |

1. Bound connection and parser resources before reading a request. Process
   one request at a time per connection. Reject an excessive declared body
   length immediately. Reserve a waiting slot before buffering the body.
2. Charge bytes before allocation, including temporary copies and responses
   awaiting a slow client. Count decoded chunks even without `Content-Length`.
   Stop at the first exceeded limit. Never collect an unbounded body to check
   its size afterward. Release reservations when their buffers are dropped.
3. Queue complete requests in FIFO order, each with its own deadline and
   reply channel. Skip expired requests and requests whose reply channel
   closed before dispatch. Do not spawn a guest task per request.
   EOF before the request is complete means invalid framing (`400`).
   After a complete request, TCP EOF alone is not cancellation: a client
   can close its write side and still read the response. Keep the request
   queued under its original deadline. A transport error observed while
   waiting can cancel the waiter; a graceful close cannot reliably do so.
4. Dispatch on the existing reactive worker in the same Wasmtime `Store`.
   Stop takes priority. When both classes remain ready, alternate one HTTP
   request and one event, preserving event queue order and timer coalescing.
   No callback preempts another. The execution budget is the lesser of one
   second and the remaining request time, including for CPU-bound guests.
5. After dispatch, a disconnect drops the reply, not the execution budget.
   Never replay a request. A missing response does not imply that a write
   failed. Bound response transmission by the remaining deadline; close the
   connection if a response has already started and cannot finish in time.

Guest `db_*` calls use the blocking storage executor, with one operation
at a time per runtime across reactive and one-shot guests. The callback
deadline includes waiting for that slot and for storage. Cancellation while
waiting for the slot submits no work. Once submitted, an operation can finish
after a `504`: the worker does not wait for it to release a storage lock
before reporting the timeout. Do not infer rollback or retry the write.
The storage job owns its inputs and slot, never a guest memory reference.

The 32 MiB payload pool reserves space for two maximum encoded responses.
Before entering Wasm the worker reserves one maximum reply, then releases
unused body capacity on return. Slow writers retain their reservation until
the reply drops. Request buffer growth reserves the new capacity before
releasing the old one. Parser buffers, connection overhead and Wasm linear
memory are separate from this pool. The connection cap closes excess sockets
before parsing. Idle connections have five seconds to send the first byte.

## Failure semantics

| Condition | HTTP result | Guest effect |
| --- | --- | --- |
| Invalid request syntax or framing | `400` | No dispatch |
| Target too long | `414` | No dispatch |
| Excessive request headers | `431` | No dispatch |
| Excessive request body | `413` | No dispatch |
| Request read deadline | `408` | No dispatch |
| No ready guest, closed admission, full queue or exhausted buffer budget | `503` | No dispatch |
| Deadline expires in queue | `504` | Skip this request; keep the instance running |
| Missing, duplicate, malformed or oversized response | `502` | Discard reply; a normally returned callback leaves the instance running |
| Guest trap | `500` | Stop the instance |
| Execution timeout | `504` | Stop the instance |

Status codes apply while the transport can still send a response. Do not
emit a second response after headers or expose trap details to clients.
Record queue depth, rejections, timeouts and callback outcomes without
logging request targets, headers or bodies.

On failure of the instance, close admission and fail pending requests with
`503`. Do not restart the guest, roll back writes or stop replication. On
graceful stop, bound the active call by the remaining shutdown budget and
retain the existing rules for `shutdown()` and final flush.

### Hot reload

During replacement, an admitted request belongs to at most one guest. Close
admission before switching, reject new work with `503` and never transfer
an executing request to the replacement. See the
[hot reload contract](../hot-reload/) for the local operator channel, queued
requests and failed replacement initialization.