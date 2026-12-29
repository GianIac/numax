# Collaborative todo: three nodes and one hot reload

Add a todo in the browser on any node, then watch it appear on the other two.
Reload just node A: its indicator changes from **Build v1** to **Build v2**,
but its URL and todos stay the same. Nodes B and C keep serving **Build v1**.
No frontend build tools or management API are needed.

## Build from the repository root

```sh
rustup target add wasm32-unknown-unknown
cargo build --locked -p nx-cli
cargo build --locked --manifest-path examples/collaborative_todo/Cargo.toml \
  --target wasm32-unknown-unknown --release
cargo build --locked --manifest-path examples/collaborative_todo/Cargo.toml \
  --target wasm32-unknown-unknown --release --features alternate-ui \
  --target-dir target/collaborative-todo-v2
```

The separate target directory keeps the second build from overwriting the first.
Run the shell commands below from the repository root. On Windows, the same
artifacts work with `target/debug/nx.exe`; use a local named pipe such as
`\\.\pipe\numax-todo-a` instead of the Unix socket, and adapt the shell syntax.

## Run three nodes on one machine

Run this setup once, choosing an unused state directory:

```sh
mkdir -m 700 "$HOME/numax-todo-demo"
```

In **each** terminal, set these variables:

```sh
STATE="$(cd "$HOME/numax-todo-demo" && pwd -P)"
NX=./target/debug/nx
V1=examples/collaborative_todo/target/wasm32-unknown-unknown/release/collaborative_todo.wasm
V2=target/collaborative-todo-v2/wasm32-unknown-unknown/release/collaborative_todo.wasm
```

Start A, B and C in separate terminals in that order. Wait for `application HTTP
listening` in each terminal before proceeding:

```sh
# A
"$NX" run --serve-http --http-listen 127.0.0.1:8081 \
  --listen 127.0.0.1:7001 --datastore-path "$STATE/a" \
  --reload-socket "$STATE/a.sock" "$V1"

# B
"$NX" run --serve-http --http-listen 127.0.0.1:8082 \
  --listen 127.0.0.1:7002 --peer 127.0.0.1:7001 \
  --datastore-path "$STATE/b" "$V1"

# C
"$NX" run --serve-http --http-listen 127.0.0.1:8083 \
  --listen 127.0.0.1:7003 --peer 127.0.0.1:7001 --peer 127.0.0.1:7002 \
  --datastore-path "$STATE/c" "$V1"
```

1. Open <http://127.0.0.1:8081/>, <http://127.0.0.1:8082/> and
   <http://127.0.0.1:8083/> in separate browser tabs or windows. All show
   **Build v1**. Add a todo on A. Wait for **Saved on this node**, then check
   that the title appears on B and C without reloading those pages.
2. In a fourth terminal with the same variables, run as the same OS user:

   ```sh
   "$NX" reload --socket "$STATE/a.sock" "$V2"
   ```

3. Refresh A's browser page at exactly the same URL. It shows **Build v2**
   with cyan accents and the original todo. B and C keep **Build v1** with
   violet accents and the same todo. Press Ctrl+C in each node terminal
   when finished; the datastores remain available for another run.

## Repeat on three LAN devices

Use a **trusted, isolated LAN** and non-confidential demo data. Application HTTP
and the default peer transport are unencrypted and unauthenticated in this
example. Anyone who can reach the application listener can read or add todos.
Do not expose either listener to the public internet. The reload endpoint
stays private to the OS user on A; do not share it over the network.

Build from the same revision on each device (or copy matching artifacts).
Create the local private state directory on each device and run one of the
commands above per device, changing the addresses as follows:

| Device | `--http-listen` | `--listen` | `--peer` |
| --- | --- | --- | --- |
| A | `192.168.1.20:8081` | `192.168.1.20:7001` | None |
| B | `192.168.1.21:8082` | `192.168.1.21:7002` | `192.168.1.20:7001` |
| C | `192.168.1.22:8083` | `192.168.1.22:7003` | `192.168.1.20:7001`, `192.168.1.21:7002` (repeat the flag) |

Substitute the actual IPs and add `--http-allow-non-loopback` to each command.
Allow the TCP ports from the demo devices if the local firewalls block them.
On each device open its own `http://<LAN-IP>:<HTTP-port>/`. Repeat the same
create, observe and refresh steps. Run `nx reload` **on A**, using its local
endpoint and the V2 artifact. The LAN procedure is separate from the loopback
check and does not establish an edit-to-visible latency result.

## Edit-to-visible latency

Time from submission on A to the UI update on B and C, measured on one host.

| Receiver | Measured | Missing | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| B | 100 | 0 | 151.4 ms | 266.0 ms | 274.3 ms | 277.6 ms |
| C | 100 | 0 | 144.8 ms | 264.4 ms | 273.2 ms | 278.3 ms |

## What replicates

Both builds read and write the same LWW-Map (`collaborative-todo:items`) through
the SDK. Each creation gets its own random ID, so adding the same title twice
creates two distinct items. A save confirmation means the local write
succeeded, not that replication has completed. The UI polls its own node about
every 250 ms after a successful read; it does not rely on guest event delivery.
An unconfirmed write is never retried automatically.

This is a small, add-only demo, not a production todo service: no editing,
deletion, authentication or pagination. The browser write request uses a
same-origin custom header; that header is not a credential. See the
[hot reload contract](../../docs/nx-site/src/content/docs/design/hot-reload.md)
for the switch and failure semantics.
