# Reactive dashboard

Two nodes use the same guest. A runs `run()` once and increments a GCounter.
B subscribes to its exact key and logs a read of B's local CRDT in `on_remote_op`.
No HTTP listener is involved. Reactive instances also log their first timer tick
and data-peer transitions. To exercise binary messages, leave B running and start
another instance with `--reactive`, a distinct datastore and `--peer` pointing
to B. On a tick it queues one probe to a connected peer. A ready recipient logs
`dashboard received binary probe` after verifying the topic and opaque bytes.

From the repository root, build the CLI and the guest:

```sh
rustup target add wasm32-unknown-unknown
cargo build -p nx-cli
cargo build --manifest-path examples/reactive_dashboard/Cargo.toml --release --target wasm32-unknown-unknown
```

1. In terminal B start the subscriber with a fresh datastore:

   ```sh
   guest=examples/reactive_dashboard/target/wasm32-unknown-unknown/release/reactive_dashboard.wasm
   target/debug/nx run --reactive "$guest" --listen 127.0.0.1:9202 --datastore-path "$(mktemp -d)/db"
   ```

2. Wait for `reactive module ready`. In terminal A start the writer:

   ```sh
   guest=examples/reactive_dashboard/target/wasm32-unknown-unknown/release/reactive_dashboard.wasm
   target/debug/nx run "$guest" --listen 127.0.0.1:9201 --peer 127.0.0.1:9202 --datastore-path "$(mktemp -d)/db"
   ```

3. B prints `[guest] dashboard:visits = 1`. Stop both processes with Ctrl-C.
   A's guest runs once; its node stays alive to replicate. Use fresh stores for
   the stated result. An event carries no snapshot, and missed events are not replayed for the guest.