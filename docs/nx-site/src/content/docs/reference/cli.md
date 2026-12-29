---
title: CLI
description: Reference for the `nx` command line interface.
---

`nx` is the Numax command line interface. It has six commands:

## Contents

- [`nx run`](#nx-run) - load and execute a WASM module
  - [Storage](#storage)
  - [Networking and peer discovery](#networking)
  - [Reactive HTTP](#reactive-http)
  - [Timing](#timing)
  - [Inspecting CRDT state](#inspecting-crdt-state)
  - [Logging](#logging)
  - [Observability](#observability)
  - [TLS / mTLS](#tls--mtls)
  - [Debug](#debug)
  - [Configuration precedence](#configuration-precedence)
- [`nx completions`](#nx-completions) - generate shell completion scripts
- [`nx migrate`](#nx-migrate) - migrate a datastore schema offline
- [`nx config`](#nx-config) - manage configuration files
- [`nx serve`](#nx-serve) - run a node without executing a WASM module
- [`nx reload`](#nx-reload) - replace a running reactive guest on a local node
- [TOML config file reference](#toml-config-file-reference)
- [Full two-node example](#full-two-node-example)

---

## nx run

```
nx run <MODULE> [OPTIONS]
```

By default, loads `<MODULE>`, starts the runtime, calls `run()` once, then exits.
If `--listen` is passed, sync is enabled and the runtime stays alive
until `--settle-for` elapses, or until SIGINT/SIGTERM if no settle window is set.

### Required

| Argument | Description |
|---|---|
| `<MODULE>` | Path to the `.wasm` file to execute |

### Storage

| Flag | Env | Description |
|---|---|---|
| `--datastore-path <PATH>` | `NX_DATASTORE_PATH` | Directory for the local sled datastore. Default: `./nx-data` |
| `--config <PATH>` | - | Path to a Numax TOML config file |

### Networking

Sync is disabled by default. Pass `--listen` to enable it.

| Flag | Env | Description |
|---|---|---|
| `--listen <ADDR>` | `NX_LISTEN` | Address to listen on (e.g. `0.0.0.0:9000`). Required for sync |
| `--peer <ADDR>` | `NX_PEER` / `NX_PEERS` | Peer address to connect to. Can be repeated. Requires `--listen` |
| `--discovery-mode <MODE>` | `NX_DISCOVERY_MODE` | `static`, `bootstrap`, `mdns`, `dns-srv`, or `file` |
| `--bootstrap-seed <URL>` | `NX_DISCOVERY_SEEDS` | Bootstrap endpoint. Can be repeated |
| `--mdns-instance <NAME>` | `NX_DISCOVERY_INSTANCE_NAME` | Local mDNS instance name |
| `--dns-srv-name <NAME>` | `NX_DISCOVERY_SERVICE_NAME` | Fully qualified DNS-SRV service name |
| `--peer-file <PATH>` | `NX_DISCOVERY_FILE` | Peer file to watch |

`NX_PEERS` accepts a comma-separated list: `NX_PEERS=127.0.0.1:9001,127.0.0.1:9002`
Dynamic discovery still requires `--listen`. Explicit `--peer` values remain an
additional static source and are not treated as bootstrap seeds.

### Reactive HTTP

`nx run --reactive app.wasm` runs a [reactive guest](../../design/event-model/)
until shutdown. It does **not** open an application socket, even when the guest
exports `on_request`. To serve a guest with `init`, `shutdown`, `memory` and
`on_request`, choose one of these commands:

```sh
# Local access at http://127.0.0.1:8080
nx run --serve-http app.wasm

# IPv6 loopback on a different port
nx run --serve-http --http-listen '[::1]:8090' app.wasm

# LAN: replace the address with one assigned to this host
nx run --serve-http --http-listen 192.168.1.20:8080 \
  --http-allow-non-loopback app.wasm
```

| Flag | Effect |
|---|---|
| `--reactive` | Run lifecycle hooks and callbacks instead of a one-shot entry point. |
| `--serve-http` | Grant `network.serve` for this invocation and run the guest in reactive mode. No separate `--reactive` flag is needed. |
| `--http-listen <IP:PORT>` | Override `127.0.0.1:8080`. Requires `--serve-http`. Use brackets for IPv6. |
| `--http-allow-non-loopback` | Permit an explicit non-loopback address, including `0.0.0.0` or `[::]`. Requires `--serve-http` and `--http-listen`. |

These options are CLI-only, not inherited from TOML or `NX_*`. A missing
export or a bind failure stops startup. A wildcard exposes
the app on all interfaces of that address family. This listener uses plain
HTTP; it does not apply peer TLS or management authentication. Restrict access
to trusted clients or use an appropriate reverse proxy.

The guest handles **all** paths, even `/api/v1/modules`. This grant neither
starts nor authorizes the management API. `--listen` is for peer sync, not
application HTTP. See the [HTTP contract](../../design/http-serving/) for
request limits, error responses and SDK usage. Stop with Ctrl-C.

To opt into local hot reload, add `--reload-socket <SOCKET>` to either
`--reactive` or `--serve-http`; see [`nx reload`](#nx-reload).

### Timing

| Flag | Description |
|---|---|
| `--wait-before-run <DURATION>` | Wait after starting sync and before calling `run()`. Gives peers time to connect. Requires `--listen` |
| `--settle-for <DURATION>` | Keep sync alive for this duration after `run()` returns, then shut down. Requires `--listen` |
| `--shutdown-timeout <DURATION>` | Maximum time allowed for graceful shutdown before returning an error |

Duration format: `500ms`, `5s`, `2m`, or a plain number (interpreted as seconds).

### Inspecting CRDT state

These flags print the final host-side value of a CRDT key after the settle window completes.
All of them require `--listen`.

| Flag | CRDT type | Output format |
|---|---|---|
| `--print-gcounter <KEY>` | GCounter | `key = 42` |
| `--print-pncounter <KEY>` | PNCounter | `key = -3` |
| `--print-lww-register <KEY>` | LWW-Register | `key = value` or `key = <unset>` |
| `--print-lww-map <KEY>` | LWW-Map | `key = {field1=val1, field2=val2}` |
| `--print-orset <KEY>` | ORSet | `key = [tag1, tag2]` |
| `--print-rga <KEY>` | RGA | `key = [item1, item2]` |

### Logging

| Flag | Env | Values | Description |
|---|---|---|---|
| `-v` / `--verbose` | - | - | Sets log level to `debug` |
| `--log-level <LEVEL>` | `NX_LOG_LEVEL` | `trace` `debug` `info` `warn` `error` | Explicit log level. Overrides `--verbose` |
| `--log-format <FORMAT>` | `NX_LOG_FORMAT` | `text` `json` | Output format for runtime logs. Default: `text` |

### Observability

| Flag | Env | Description |
|---|---|---|
| `--observability-listen <ADDR>` | `NX_OBSERVABILITY_LISTEN` | Expose a local HTTP metrics endpoint (e.g. `127.0.0.1:9100`) |
| `--tokio-console` | — | Expose opt-in Tokio task diagnostics from an instrumented build |

`tokio-console` support is excluded from normal builds. Build and run the CLI explicitly with Tokio's experimental instrumentation enabled:

```bash
RUSTFLAGS="--cfg tokio_unstable" cargo run -p nx-cli \
  --features tokio-console -- run module.wasm --tokio-console
```

Then connect from another terminal with `tokio-console`. The subscriber listens on `127.0.0.1:6669` by default; use `TOKIO_CONSOLE_BIND` to select another address. Keep this diagnostic endpoint bound to a trusted interface.

### TLS / mTLS

TLS is optional. To enable it, provide `--tls-cert` and `--tls-key` together.
For mTLS (mutual authentication), also provide `--tls-ca`.

| Flag | Env | Description |
|---|---|---|
| `--tls-cert <PATH>` | `NX_TLS_CERT` | Path to this node's TLS certificate (PEM) |
| `--tls-key <PATH>` | `NX_TLS_KEY` | Path to this node's TLS private key (PEM) |
| `--tls-ca <PATH>` | `NX_TLS_CA` | Path to the CA certificate used to verify peers (PEM). Enables mTLS |
| `--allowed-peers <ID1,ID2,...>` | `NX_ALLOWED_PEERS` | Comma-separated allowlist of peer NodeIds (hex). Requires `--tls-ca` |
| `--tls-insecure` | `NX_TLS_INSECURE` | Skip TLS certificate verification. **Development only. Never use in production.** |

Rules:
- `--tls-cert` and `--tls-key` must always be provided together.
- `--tls-insecure` is mutually exclusive with `--tls-ca` and `--allowed-peers`.
- `--allowed-peers` requires `--tls-ca`.

### Debug

| Flag | Description |
|---|---|
| `--debug-protocol` | Use JSON instead of bincode for the sync wire protocol. Useful for inspecting traffic with a packet capture tool. Requires `--listen` |

### Configuration precedence

When a flag has a corresponding environment variable and a TOML file entry,
the resolution order is:

```
CLI flags > NX_* environment variables > TOML config file > runtime defaults
```

---

## nx completions

```
nx completions <SHELL>
```

Generates shell completion scripts for the Numax CLI.

### Arguments

| Argument | Description | Values |
|---|---|---|
| `<SHELL>` | Target shell for completions | `bash`, `elvish`, `fish`, `powershell`, `zsh` |

Example:

```bash
nx completions zsh > ~/.zfunc/_nx
```

## nx migrate

```
nx migrate [OPTIONS]
```

Opens an existing local datastore, runs the registered schema migrations,
flushes the store, and exits. Run this while no `nx run` process is using the
same datastore.

| Flag | Default | Description |
|---|---|---|
| `--datastore-path <PATH>` | `./nx-data` | Existing datastore directory to migrate |
| `--max-records <COUNT>` | `512` | Maximum records processed per migration batch |
| `--max-bytes <BYTES>` | `4MiB` | Maximum bytes processed per migration batch, including generated mutations |

Example:

```bash
nx migrate --datastore-path ./node-a-data
```

---

## nx config

### nx config init

```
nx config init [--output <PATH>] [--force]
```

Generates a commented Numax TOML configuration file with all available fields and their defaults.

| Flag | Default | Description |
|---|---|---|
| `--output <PATH>` | `numax.toml` | Where to write the file |
| `--force` | - | Overwrite the file if it already exists |

Example:

```bash
nx config init --output node-a.toml
```

The generated file looks like this:

```toml
# Numax configuration file.
# Precedence: CLI flags > NX_* environment variables > this file > defaults.

[storage]
datastore_path = "./nx-data"

[network]
listen = "0.0.0.0:9000"
peers = []
serialization_format = "bincode"

[tls]
# cert = "./certs/node.pem"
# key = "./certs/node-key.pem"
# ca = "./certs/ca.pem"
allowed_peers = []
insecure = false

[observability]
# listen = "127.0.0.1:9100"
log_level = "info"
log_format = "text"
request_timeout_secs = 5

[management]
# listen = "127.0.0.1:9102"
# token_file = "./management.token"
allow_non_loopback = false
request_timeout_secs = 10

[limits]
max_peers = 64
queued_ops_limit = 10000
op_log_limit = 10000
seen_ops_limit = 100000
max_message_size = "16MiB"
socket_timeout_secs = 30
reconnect_initial_delay = "500ms"
reconnect_max_delay = "30s"
peer_dead_after_failures = 3
anti_entropy_interval = "30s"
gossip_fanout_constant = 3
gossip_max_fanout = 64
gossip_min_bytes_per_second = 65536
gossip_max_bytes_per_second = 4194304
gossip_burst_bytes = "256KiB"

[discovery]
mode = "static"
# cluster_id = "default"
# advertised_endpoint = "127.0.0.1:9000"
# max_candidates = 1024
# Bootstrap: seeds, refresh_interval, retry_initial, retry_max, stale_after, max_seeds
# mDNS: instance_name, max_instances
# DNS-SRV: service_name, retry_interval, max_refresh_interval
# File: path, poll_interval, max_file_bytes
```

### nx config validate

```
nx config validate [--config <PATH>]
```

Parses and validates a TOML config file without running a module.
Exits with a non-zero code and an error message if the file is invalid.

| Flag | Default | Description |
|---|---|---|
| `--config <PATH>` | `numax.toml` | Path to the config file to validate |

Example:

```bash
nx config validate --config node-a.toml
# configuration is valid: node-a.toml
```

### nx config show

```
nx config show --config <PATH> --effective
```

Resolves and prints the effective configuration after applying CLI flags, environment
variables, the config file, and runtime defaults - in that order.

| Flag | Default | Description |
|---|---|---|
| `--config <PATH>` | `numax.toml` | Path to the config file |
| `--effective` | - | Required. Prints the fully resolved config |

Example:

```bash
nx config show --config node-a.toml --effective
```

---

## nx serve

```
nx serve [OPTIONS]
```

Starts the datastore and any configured sync, observability or management
services without requiring a WASM module. The node remains active until SIGINT,
SIGTERM or SIGHUP, including when sync is disabled, and then performs a graceful
shutdown.

`nx serve` accepts the storage, networking, logging, observability, TLS, debug
protocol and shutdown options documented below for `nx run`. It rejects
module-only options such as `--settle-for`, `--wait-before-run` and `--print-*`.
Configuration precedence is identical for both commands.

```bash
nx serve --config numax.toml
```

The Management API starts on `127.0.0.1:9102` when `[management].token_file` or
`NX_MANAGEMENT_TOKEN` is configured. It stops accepting requests and drains
active connections before the runtime shuts down. Authenticated v1 endpoints
register and run modules and inspect modules, peers, application keys, health
and readiness. See the [Management API guide](/numax/guides/management-api/).

If sync, observability and management are all disabled, the process still waits
for a shutdown signal and logs a warning.

---

## nx reload

```sh
nx reload --socket <SOCKET> <WASM>
```

The target node must have been started with `nx run --reactive` or
`nx run --serve-http` and `--reload-socket <SOCKET>`. Run `nx reload` as
the same OS user in a second terminal. Use the same endpoint for both commands.

**Linux and macOS:** use a Unix socket in a private directory. `pwd -P`
resolves symlinks such as `/tmp` on macOS.

```sh
mkdir -m 700 ./nx-control
nx run --serve-http --reload-socket "$(pwd -P)/nx-control/node.sock" app.wasm
nx reload --socket "$(pwd -P)/nx-control/node.sock" replacement.wasm
```

**Windows (PowerShell):** use a local named pipe, not a filesystem path or
a remote host. Choose a different pipe name for each running node.

```powershell
nx run --serve-http --reload-socket '\\.\pipe\numax-demo' app.wasm
nx reload --socket '\\.\pipe\numax-demo' replacement.wasm
```

The CLI sends the replacement file (up to 16 MiB),
not its path; the node does not have to resolve the path. The application
and management HTTP endpoints do not support reload.

The replacement keeps the same listener and datastore but starts with
fresh guest memory. Invalid exports leave the old guest serving. If the
replacement's `init()` fails, the old guest resumes, but effects that
already occurred are not rolled back. There is no automatic retry after
a lost reply. See the [hot reload contract](../../design/hot-reload/) for
the switch and shutdown behavior.

---

## TOML config file reference

A config file can provide any subset of the following sections.
All fields are optional. Unknown fields are rejected.

### [storage]

```toml
[storage]
datastore_path = "./nx-data"
```

| Field | Type | Description |
|---|---|---|
| `datastore_path` | path | Directory for the local sled datastore |

### [network]

```toml
[network]
listen = "0.0.0.0:9000"
peers = ["127.0.0.1:9001"]
serialization_format = "bincode"
```

| Field | Type | Values | Description |
|---|---|---|---|
| `listen` | string | `host:port` | Address to listen on. Required for sync |
| `peers` | string[] | `host:port` | Peer addresses to connect to |
| `serialization_format` | string | `bincode` `json` | Wire format. Default: `bincode` |

### [tls]

```toml
[tls]
cert = "./certs/node.pem"
key = "./certs/node-key.pem"
ca = "./certs/ca.pem"
allowed_peers = ["node-a", "node-b"]
insecure = false
```

| Field | Type | Description |
|---|---|---|
| `cert` | path | Node certificate (PEM) |
| `key` | path | Node private key (PEM) |
| `ca` | path | CA certificate for peer verification (PEM). Enables mTLS |
| `allowed_peers` | string[] | Allowlist of peer NodeIds |
| `insecure` | bool | Skip verification. Development only |

### [observability]

```toml
[observability]
listen = "127.0.0.1:9100"
log_level = "info"
log_format = "text"
request_timeout_secs = 5
```

| Field | Type | Values | Description |
|---|---|---|---|
| `listen` | string | `host:port` | HTTP metrics endpoint address |
| `log_level` | string | `trace` `debug` `info` `warn` `error` | Log verbosity |
| `log_format` | string | `text` `json` | Log output format |
| `request_timeout_secs` | integer | > 0 | Observability request timeout in seconds |

### [management]

```toml
[management]
listen = "127.0.0.1:9102"
token_file = "./management.token"
allow_non_loopback = false
request_timeout_secs = 10
```

The listener is disabled without a token. `NX_MANAGEMENT_TOKEN` overrides the
token file and is never printed by `nx config show`. Non-loopback binds require
`allow_non_loopback = true`; protect external traffic with TLS or a
TLS-terminating reverse proxy.

### [limits]

```toml
[limits]
max_peers = 64
queued_ops_limit = 10000
op_log_limit = 10000
seen_ops_limit = 100000
max_message_size = "16MiB"
socket_timeout_secs = 30
reconnect_initial_delay = "500ms"
reconnect_max_delay = "30s"
peer_dead_after_failures = 3
anti_entropy_interval = "30s"
gossip_fanout_constant = 3
gossip_max_fanout = 64
gossip_min_bytes_per_second = 65536
gossip_max_bytes_per_second = 4194304
gossip_burst_bytes = "256KiB"
```

| Field | Type | Description |
|---|---|---|
| `max_peers` | integer | Maximum number of connected peers |
| `queued_ops_limit` | integer | Maximum ops queued for broadcast |
| `op_log_limit` | integer | Maximum ops kept in the local op-log |
| `seen_ops_limit` | integer | Maximum op IDs tracked for deduplication |
| `max_message_size` | string | Maximum sync message size (e.g. `16MiB`, `4KiB`) |
| `socket_timeout_secs` | integer | Socket read/write timeout in seconds |
| `reconnect_initial_delay` | duration | Initial backoff before reconnecting to a peer |
| `reconnect_max_delay` | duration | Maximum backoff for reconnect attempts |
| `peer_dead_after_failures` | integer | Consecutive failures before a peer is marked dead |
| `anti_entropy_interval` | duration | Interval between anti-entropy repair cycles |
| `gossip_fanout_constant` | nonnegative integer | Additive constant `c` in `ceil(log2(N)) + c`; default `3` |
| `gossip_max_fanout` | positive integer | Maximum immediate-push recipients; default `64`, also limited by eligible active connections |
| `gossip_min_bytes_per_second` | positive integer | Per-peer lower bound for adaptive gossip pacing; default `65536` |
| `gossip_max_bytes_per_second` | positive integer | Per-peer upper/initial gossip byte rate; default `4194304`; must be at least the minimum |
| `gossip_burst_bytes` | byte size | Positive burst credit; default `256KiB`; one larger legal frame can overdraw the bucket and must be repaid |

`reconnect_initial_delay` and `reconnect_max_delay` must be provided together.
`reconnect_initial_delay` must be less than or equal to `reconnect_max_delay`.

Fanout estimates N from the union of the local identity, `Alive`/`Suspect`
membership identities and active data-peer identities, deduplicated by `NodeId`.
Only active connections are recipients. They rotate in a deterministic order
hashed by local identity and address; remote forwarding excludes the immediate
sender. These TOML settings do not create or repair connections and have no
dedicated CLI flags or environment overrides. The default is `c = 3`; see the
[fanout policy](/numax/design/peer-discovery/#fanout) for estimation and bounds.

### [discovery]

```toml
[discovery]
mode = "static"
```

| Field | Type | Values | Description |
|---|---|---|---|
| `mode` | string | `static`, `bootstrap`, `mdns`, `dns-srv`, `file` | Peer discovery provider |

Provider selectors are `seeds` for bootstrap, `instance_name` for mDNS,
`service_name` for DNS-SRV, and `path` for file discovery. See the
[configuration reference](/numax/reference/config/) for all tuning fields and environment variables.

---

## Full two-node example

```bash
# Generate config files
nx config init --output node-a.toml --force
nx config init --output node-b.toml --force

# Edit node-a.toml: set listen = "0.0.0.0:9000", peers = ["127.0.0.1:9001"]
# Edit node-b.toml: set listen = "0.0.0.0:9001", peers = ["127.0.0.1:9000"]

# Validate
nx config validate --config node-a.toml
nx config validate --config node-b.toml

# Inspect resolved config
nx config show --config node-a.toml --effective

# Run
nx run my_module.wasm --config node-a.toml --settle-for 5s --print-gcounter counter:visits
nx run my_module.wasm --config node-b.toml --settle-for 5s --print-gcounter counter:visits
```
