<p align="center">
  <img width="240" alt="Numax" src="./docs/nx-site/src/assets/brand/numax-mark.png" />
</p>

# numax

[![Docs](https://img.shields.io/badge/docs-site-blue)](https://gianiac.github.io/numax/)
[![Whitepaper](https://img.shields.io/badge/docs-whitepaper-blue)](https://gianiac.github.io/numax/whitepaper/)
[![Showcase](https://img.shields.io/badge/community-showcase-2ea44f)](https://gianiac.github.io/numax/showcase/)
[![Good First Issues](https://img.shields.io/github/issues/GianIac/numax/good%20first%20issue?label=good%20first%20issues&color=7057ff)](https://github.com/GianIac/numax/issues?q=is%3Aopen+is%3Aissue+label%3A%22good+first+issue%22)
[![Roadmap](https://img.shields.io/badge/project-roadmap-orange)](https://gianiac.github.io/numax/roadmap/)

A portable runtime for distributed apps. Written in Rust.

Three things, and only three:

1. Runs WebAssembly modules in an isolated sandbox.
2. Has a local embedded key/value datastore, state lives next to the code.
3. Syncs state across nodes with CRDTs and gossip.

Run a WASM module once or keep it running to handle events and HTTP requests.
Ordinary key/value writes stay local. CRDT updates replicate between peers.

<p align="center">
  <img src="./docs/numax-demo.gif" width="1200" alt="demo">
</p>

---

## Why

Building distributed software today is heavier than the problem it's trying to solve.
Containers, orchestrators, remote databases, ad-hoc sync layers, three different toolchains depending on where the code runs.

numax tries a different path: keep the runtime tiny, keep the state local, let CRDTs handle convergence.
The hard parts of distributed systems don't disappear, but you stop paying for the ones you didn't actually need.

---

## Quickstart

[`Quickstart in 5 Minutes`](https://gianiac.github.io/numax/getting-started/quickstart-5-min/).

Prebuilt `nx` binaries (Linux, macOS, Windows) with `SHA256SUMS`, Sigstore
signatures and SBOMs are available on the
[Releases page](https://github.com/GianIac/numax/releases).

Or build from source:

```bash
git clone https://github.com/GianIac/numax
cd numax
cargo build --release
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown --manifest-path examples/distributed_counter/Cargo.toml
export NX=./target/release/nx
export WASM=examples/distributed_counter/target/wasm32-unknown-unknown/release/distributed_counter.wasm
```

### Manual peers

Run the `distributed_counter` example in two terminals on the **same machine**.
Set `NX` and `WASM` as above in both terminals, use fresh `data-a`/`data-b`
directories, and start the commands within a few seconds of each other:

```bash
# Node A
$NX run $WASM \
    --listen 0.0.0.0:9000 \
    --peer 127.0.0.1:9001 \
    --wait-before-run 1500ms --settle-for 5s \
    --print-gcounter counter:visits \
    --datastore-path ./data-a -v

# Node B
$NX run $WASM \
    --listen 0.0.0.0:9001 \
    --peer 127.0.0.1:9000 \
    --wait-before-run 1500ms --settle-for 5s \
    --print-gcounter counter:visits \
    --datastore-path ./data-b -v
```

Here the peer addresses are supplied manually. Each guest increments once;
both commands should print `counter:visits = 2` after settling, then exit.

You can also move the node settings into TOML files and keep the command line
focused on run-specific options:

```toml
# node-a.toml
[storage]
datastore_path = "./data-a"

[network]
listen = "0.0.0.0:9000"
peers = ["127.0.0.1:9001"]
serialization_format = "bincode"

[discovery]
mode = "static"
```

```bash
$NX config validate --config node-a.toml
$NX config show --config node-a.toml --effective

$NX run $WASM \
    --config node-a.toml \
    --settle-for 5s \
    --print-gcounter counter:visits
```

To start the configured node without executing a WASM module, use the daemon
command:

```bash
$NX serve --config node-a.toml
```

Runtime precedence is explicit: CLI flags override `NX_*` environment
variables, environment variables override the TOML file, and the file overrides
runtime defaults. The distributed examples below include full two-node TOML
setups.

### Automatic peer discovery

Try **three nodes on the same machine**, discovering each other with **mDNS**.
Open three terminals in `numax/`. In each, set `NX` and `WASM` as above, then set
your machine's LAN IPv4 (replace the example address):

```bash
export LAN_IP=192.168.1.20
```

Use fresh `auto-a`, `auto-b`, `auto-c` directories and stop other Numax demos.
Start these within a few seconds of each other, **one per terminal**:

```bash
# Terminal 1
$NX run $WASM --listen "$LAN_IP:9001" \
    --discovery-mode mdns --mdns-instance node-a --datastore-path ./auto-a \
    --wait-before-run 10s --settle-for 45s --print-gcounter counter:visits

# Terminal 2
$NX run $WASM --listen "$LAN_IP:9002" \
    --discovery-mode mdns --mdns-instance node-b --datastore-path ./auto-b \
    --wait-before-run 10s --settle-for 45s --print-gcounter counter:visits

# Terminal 3
$NX run $WASM --listen "$LAN_IP:9003" \
    --discovery-mode mdns --mdns-instance node-c --datastore-path ./auto-c \
    --wait-before-run 10s --settle-for 45s --print-gcounter counter:visits
```

After about a minute, all three should print **`counter:visits = 3`** and exit.
No peer addresses to configure: each node announces itself and finds the others.

Use a trusted LAN with multicast UDP **5353** and TCP **9001–9003** allowed.
Firewalls, Wi-Fi client isolation, VLANs or VPNs can block discovery; this demo
uses unencrypted TCP. See the [quickstart](https://gianiac.github.io/numax/getting-started/quickstart-5-min/)
for the walkthrough and [LAN demo](./examples/discovery_lan) for separate devices.

---

## Writing a guest module

[`Your first module`](https://gianiac.github.io/numax/getting-started/your-first-module/)

A minimal module using the local datastore:

```rust
use nx_sdk::{db, log};

#[no_mangle]
pub extern "C" fn run() {
    db::set("hello", b"numax").unwrap();
    log("done.");
}
```

Or with a replicated CRDT counter:

```rust
use nx_sdk::{log, crdt::gcounter};

#[no_mangle]
pub extern "C" fn run() {
    gcounter::inc("visits", 1).unwrap();
    let v = gcounter::value("visits").unwrap();
    log(&format!("visits: {}", v));
}
```

Same module, any node. State stays local. Sync happens through the runtime.

### Serving a reactive HTTP guest

For a module exporting `init`, `shutdown`, `memory` and `on_request`, grant
application HTTP access explicitly:

```sh
nx run --serve-http app.wasm
```

This runs the guest in reactive mode at `http://127.0.0.1:8080` without enabling node
management. See the [CLI reference](docs/nx-site/src/content/docs/reference/cli.md#reactive-http) for custom addresses and the separate opt-in for LAN access.

> To replace the guest without restarting the node, start it with `--reload-socket` and use `nx reload` from the same machine. The listener, peer connections and confirmed CRDT writes survive the switch. HTTP may briefly return `503`; guest memory and globals start fresh. See the [local reload instructions](docs/nx-site/src/content/docs/design/hot-reload.md) or try the [three-node Collaborative Todo demo](examples/collaborative_todo/README.md).

---

## Learn more and Try Numax !

- [`Documentation`](https://gianiac.github.io/numax/) - guides, concepts and reference pages.
- [`Whitepaper`](https://gianiac.github.io/numax/whitepaper/) - the vision, the architecture, the principles.
- [`Roadmap`](https://gianiac.github.io/numax/roadmap/) - where we are, where we're going, what's still missing.
- [`Host API`](https://gianiac.github.io/numax/reference/host-api/) - the host API available to WASM modules.
- [`examples/distributed_magnets`](./examples/distributed_magnets) - adaptive Magnetic Optimization Algorithm swarm.
- [`examples/distributed_ants`](./examples/distributed_ants) - distributed Ant Colony Optimization swarm.
- [`examples/discovery_lan`](./examples/discovery_lan) - LAN discovery, CRDT replication and restart recovery
- [`examples/distributed_inventory`](./examples/distributed_inventory) - replicated PNCounter inventory.
- [`examples/distributed_status`](./examples/distributed_status) - replicated LWW-Register status.
- [`examples/distributed_tags`](./examples/distributed_tags) - replicated ORSet tags.
- [`examples/distributed_settings`](./examples/distributed_settings) - replicated LWW-Map settings.
- [`examples/distributed_comments`](./examples/distributed_comments) - replicated RGA comments.

---

## A small ask

If numax interests you - if you think the idea is worth something - drop a star !

Right now it's pretty much the only signal I have to understand whether this is worth pushing further.

---

## Try it. Break it. Tell me.

numax is in its first stable release line. It is usable, but still early: focused feedback matters a lot.

- Clone it, run the examples, see if the two nodes really converge on your machine.
- Write a tiny module of your own and try to break the sandbox or the sync.
- If something behaves in a way you didn't expect - open an issue. Even a small one. Especially a small one.
- If you have an opinion on the design, the host API, the CRDT model - open an issue for that too.

There's no community to pretend already exists. There's a project, an idea, and a door that's open.
If you walk through it now, you're early. That's the best moment to leave a mark.

ps: If you'd like to help, take a look at [CONTRIBUTING.md](./CONTRIBUTING.md).

- GianIac

---

**License:** Apache 2.0
