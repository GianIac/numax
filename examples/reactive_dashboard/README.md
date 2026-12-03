# Reactive dashboard: inventory reorder alert

Two shops sell from a shared stock of 10 units. A sale of four units at either
shop alone would leave six, above the reorder threshold of five. When the
warehouse receives both sales, it sees two units left and raises a reorder alert.
Neither shop has to call the dashboard or decide when to reorder.

The warehouse runs a long-lived WASM guest (`nx run --reactive`). Numax calls
`on_remote_op` **after applying a newly accepted remote operation locally**.
The guest reads its node's current PNCounter for `inventory:sku-1` and opens or
closes the alert. The shops use the existing
[one-shot inventory guest](../distributed_inventory/README.md). No HTTP server
or polling loop is needed.

## Run the demo

Build from the repository root:

```sh
rustup target add wasm32-unknown-unknown
cargo build -p nx-cli
cargo build --manifest-path examples/distributed_inventory/Cargo.toml \
  --release --target wasm32-unknown-unknown
cargo build --manifest-path examples/reactive_dashboard/Cargo.toml \
  --release --target wasm32-unknown-unknown --example inventory_watch
```

Open three terminals at the repository root: **Warehouse**, **North**, and
**South**. Run the blocks one at a time. Look for the stock and alert lines
in **Warehouse**, not in the shops' terminals.

### 1. Warehouse: start the reactive guest

```sh
RUST_LOG=nx_core=info target/debug/nx run --reactive \
  examples/reactive_dashboard/target/wasm32-unknown-unknown/release/examples/inventory_watch.wasm \
  --listen 127.0.0.1:19202 --datastore-path "$(mktemp -d)/db"
```

Wait for `reactive module ready` and leave this terminal running. If you see
`Address already in use`, Warehouse did not start. Pick another free port and
replace `19202` in the Warehouse command and all the shop commands below.
The shops listen on `:0`, so the OS chooses their ports.

### 2. North: add 10 units, then sell 4

In the **North** terminal:

```sh
inventory=examples/distributed_inventory/target/wasm32-unknown-unknown/release/distributed_inventory.wasm
north_db="$(mktemp -d)/db"
NX_INVENTORY_ACTION=restock target/debug/nx run "$inventory" \
  --listen 127.0.0.1:0 --peer 127.0.0.1:19202 --datastore-path "$north_db"
```

When Warehouse prints `[guest] inventory:sku-1 stock=10 OK`, press `Ctrl-C`
**in North only**. In the same North terminal, reuse its datastore to make a sale:

```sh
NX_INVENTORY_ACTION=sale target/debug/nx run "$inventory" \
  --listen 127.0.0.1:0 --peer 127.0.0.1:19202 --datastore-path "$north_db"
```

Warehouse prints `[guest] inventory:sku-1 stock=6 OK`. Six is above the
reorder threshold of five. Leave North running.

### 3. South: sell 4 more units

In the **South** terminal:

```sh
inventory=examples/distributed_inventory/target/wasm32-unknown-unknown/release/distributed_inventory.wasm
south_db="$(mktemp -d)/db"
NX_INVENTORY_ACTION=sale target/debug/nx run "$inventory" \
  --listen 127.0.0.1:0 --peer 127.0.0.1:19202 --datastore-path "$south_db"
```

Look in **Warehouse**:

```text
[guest] inventory:sku-1 stock=2 REORDER
```

**This is the reactive step.** South only records its sale. Numax replicates
and applies it at Warehouse, then invokes the running guest's `on_remote_op`
callback. The guest reads the local stock of two and opens the alert.

### Optional: see the alert stay open, then clear

Stop North and South with `Ctrl-C`, but leave Warehouse running. In North,
record a return of two units:

```sh
NX_INVENTORY_ACTION=return target/debug/nx run "$inventory" \
  --listen 127.0.0.1:0 --peer 127.0.0.1:19202 --datastore-path "$north_db"
```

Warehouse prints `[guest] inventory:sku-1 stock=4 BELOW THRESHOLD` without
opening another alert. Stop North, then add ten units from South:

```sh
NX_INVENTORY_ACTION=restock target/debug/nx run "$inventory" \
  --listen 127.0.0.1:0 --peer 127.0.0.1:19202 --datastore-path "$south_db"
```

Warehouse prints `[guest] inventory:sku-1 stock=14 STOCK RESTORED`. When
you are done, stop any remaining demo processes with `Ctrl-C`.

The event is a prompt to read local state, not a snapshot. If writes arrive
close together, a read may already include later operations. Notifications are
best-effort and are not replayed to the guest on restart. This demo tracks the
alert in memory from the updates it observes; it does not reconstruct alerts
from an existing datastore at startup, reserve stock, or place orders.

The default `reactive_dashboard.wasm` target is still used by the separate
technical smoke test for counter, timer, peer and binary-message callbacks.