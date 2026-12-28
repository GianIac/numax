---
title: nx-cli
description: Command line frontend for Numax.
---

`nx-cli` is the entry point for every user interaction with Numax.
It parses flags, resolves configuration from four sources, validates the result,
and hands a fully-built `RuntimeConfig` to `nx-core`. It never contains runtime logic.

**Produces:** the `nx` binary (`crates/nx-cli/src/main.rs`, `[[bin]] name = "nx"`).

---

## Responsibilities

| Responsibility | Where |
|---|---|
| Parse CLI flags | `main.rs` - `Cli` enum via clap |
| Read and validate TOML config files | `config.rs` - `RunFileConfig`, `validate_run_file_config` |
| Read environment variables | `config.rs` - `EnvRunConfig::from_env` |
| Resolve precedence (CLI > env > file > defaults) | `config.rs` - `EffectiveRunConfig::resolve` |
| Validate flag combinations (TLS, sync, settle) | `config.rs` - `validate_tls_flags`, `validate_settle_mode`, etc. |
| Build runtime, discovery and Management API configuration | `config.rs` - `build_sync_config`, `resolve_discovery_config`, `build_tls_config`, `build_observability_config`, `build_management_config` |
| Coordinate daemon and Management API lifecycle | `main.rs` - `Cli::Serve` |
| Initialize logging and optional Tokio Console diagnostics | `config.rs` - `init_logging` |
| Generate `numax.toml` template | `config.rs` - `CONFIG_TEMPLATE`, `init_config_file` |
| Print effective resolved config | `config.rs` - `EffectiveRunConfig::render_effective_toml` |

---

## Command structure

| Command | Purpose |
| --- | --- |
| `nx run <MODULE> [OPTIONS]` | Start a runtime and execute a WASM module. |
| `nx serve [OPTIONS]` | Start a node without a guest module. |
| `nx config init [--output PATH] [--force]` | Write a configuration template. |
| `nx config validate [--config PATH]` | Validate configuration. |
| `nx config show --config PATH --effective` | Print resolved configuration. |
| `nx migrate [--datastore-path PATH]` | Migrate a stopped datastore with bounded batches. |
| `nx completions <SHELL>` | Generate shell completion scripts. |

Defined in `main.rs` as:

```rust
enum Cli {
    Run { module, reactive, http, node, ... },
    Serve { node },
    Config { command: ConfigCommand },
}

enum ConfigCommand {
    Init { output, force },
    Validate { config },
    Show { config, effective },
}
```

All parsing is done by clap `#[derive(Parser)]`. No manual argument parsing.

`HttpArgs` belongs only to `run`. Its [reactive HTTP options](../../cli/#reactive-http)
are deliberately outside the shared node configuration pipeline: neither a
config file nor an environment variable can grant `network.serve`. The
`--serve-http` flag grants it explicitly and selects reactive execution. The CLI
validates the address before starting services and passes the application
listener to `nx-api` without a management control handle.

---

## Configuration resolution pipeline

This is the core of `nx-cli`. Every flag has up to four sources. The pipeline is:

| Priority | Source |
| --- | --- |
| 1 — highest | CLI flags |
| 2 | `NX_*` environment variables |
| 3 | TOML configuration |
| 4 — lowest | Runtime defaults |

The entry point is `EffectiveRunConfig::resolve(cli, file_config)` which internally calls
`resolve_with_env(cli, EnvRunConfig::from_env()?, file_config)`.

### Structs involved

**`RunCliOptions`** - what came from the command line flags.

```rust
pub struct RunCliOptions {
    pub datastore_path: Option<PathBuf>,
    pub listen: Option<String>,
    pub peers: Vec<String>,
    pub observability_listen: Option<String>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
    pub allowed_peers: Option<String>,
    pub tls_insecure: bool,
    pub debug_protocol: bool,
    pub verbose: bool,
    pub log_level: Option<String>,
    pub log_format: Option<LogFormat>,
    pub discovery_mode: Option<DiscoveryMode>,
    pub bootstrap_seeds: Vec<String>,
    pub mdns_instance: Option<String>,
    pub dns_srv_name: Option<String>,
    pub peer_file: Option<PathBuf>,
}
```

**`EnvRunConfig`** - what came from `NX_*` environment variables.

Built by `EnvRunConfig::from_env()`. Each field maps to one env var:

| Field | Env var | Notes |
|---|---|---|
| `datastore_path` | `NX_DATASTORE_PATH` | |
| `listen` | `NX_LISTEN` | |
| `peers` | `NX_PEER` + `NX_PEERS` | additive - both used if set |
| `observability_listen` | `NX_OBSERVABILITY_LISTEN` | |
| `management_listen` | `NX_MANAGEMENT_LISTEN` | Management API only starts under `nx serve` when a token is configured |
| `management_token` | `NX_MANAGEMENT_TOKEN` | Secret; debug and effective output are redacted |
| `management_token_file` | `NX_MANAGEMENT_TOKEN_FILE` | Overridden by `NX_MANAGEMENT_TOKEN` |
| `tls_cert` | `NX_TLS_CERT` | |
| `tls_key` | `NX_TLS_KEY` | |
| `tls_ca` | `NX_TLS_CA` | |
| `allowed_peers` | `NX_ALLOWED_PEERS` | comma-separated |
| `tls_insecure` | `NX_TLS_INSECURE` | `1/true/yes/on` or `0/false/no/off` |
| `serialization_format` | `NX_SERIALIZATION_FORMAT` | `bincode` or `json` |
| `log_level` | `NX_LOG_LEVEL` | |
| `log_format` | `NX_LOG_FORMAT` | `text` or `json` |
| discovery settings | `NX_DISCOVERY_*` | Mode and provider-specific values |

**`RunFileConfig`** - what came from `numax.toml`. Sections:

```rust
pub struct RunFileConfig {
    pub network:      Option<NetworkFileConfig>,
    pub tls:          Option<TlsFileConfig>,
    pub storage:      Option<StorageFileConfig>,
    pub limits:       Option<LimitsFileConfig>,
    pub observability: Option<ObservabilityFileConfig>,
    pub management:   Option<ManagementFileConfig>,
    pub discovery:    Option<DiscoveryFileConfig>,
}
```

All structs use `#[serde(deny_unknown_fields)]` - unknown keys in the TOML are rejected at parse time.

**`EffectiveRunConfig`** - the final merged result used to configure `nx-core`
and the optional `nx-api` listener.

```rust
pub struct EffectiveRunConfig {
    pub datastore_path: Option<PathBuf>,
    pub sync:           Option<SyncConfig>,
    pub observability:  Option<ObservabilityConfig>,
    pub management:     Option<ManagementConfig>,
    pub discovery:      RuntimeDiscoveryConfig,
    pub log_level:      String,
    pub log_format:     LogFormat,
}
```

---

## Sync enablement logic

Sync is not always enabled. `build_sync_config` decides:

- If no `listen` is set and no sync-related inputs exist anywhere → sync disabled, returns `None`.
- If any sync-related field is present (env, file, TLS, format) but `listen` is missing → **error**. Dialer-only mode is not supported.
- If `listen` is set → sync enabled, `SyncConfig` is built and returned.

`force_enabled` is also `true` for dynamic discovery. Dynamic modes therefore
require a listen address. Explicit peers remain a separate static provider and
are composed with the selected dynamic provider.

---

## Validation functions

All validation happens before the runtime starts. Errors are returned as `anyhow::Result`.

| Function | What it checks |
|---|---|
| `validate_tls_flags` | `cert`+`key` must be together; `insecure` mutually exclusive with `ca`/`allowed_peers`; `allowed_peers` requires `ca` |
| `validate_settle_mode` | `--settle-for` requires `--listen` |
| `validate_wait_before_run` | `--wait-before-run` requires `--listen` |
| `validate_print_gcounter` | `--print-gcounter` requires `--listen` |
| `validate_print_pncounter` | `--print-pncounter` requires `--listen` |
| `validate_print_lww_register` | `--print-lww-register` requires `--listen` |
| `validate_print_lww_map` | `--print-lww-map` requires `--listen` |
| `validate_print_orset` | `--print-orset` requires `--listen` |
| `validate_print_rga` | `--print-rga` requires `--listen` |
| `validate_run_file_config` | full TOML structural validation: non-empty fields, valid paths, consistent limit pairs, non-zero values |

---

## Parsers

### `parse_duration`

Accepts: `500ms`, `5s`, `2m`, or plain integer (seconds). Zero is rejected.
Used by clap as a `value_parser` for `--settle-for`, `--wait-before-run`, `--shutdown-timeout`.

```rust
parse_duration("500ms") // Ok(Duration::from_millis(500))
parse_duration("5s")    // Ok(Duration::from_secs(5))
parse_duration("2m")    // Ok(Duration::from_secs(120))
parse_duration("3")     // Ok(Duration::from_secs(3))
parse_duration("0s")    // Err - zero is rejected
parse_duration("soon")  // Err - invalid
```

### `parse_byte_size`

Accepts: `16MiB`, `4KiB`, `128` (bytes), with optional space (`16 MiB`). Zero is rejected.
Used to validate `limits.max_message_size` in the TOML file.

```rust
parse_byte_size("16MiB")   // Ok(16 * 1024 * 1024)
parse_byte_size("4 KiB")   // Ok(4 * 1024)
parse_byte_size("128")      // Ok(128)
parse_byte_size("0MiB")     // Err - zero is rejected
```

---

## Logging setup

`init_logging(log_level, log_format, tokio_console)` initializes `tracing_subscriber` once, before Numax starts its application and sync tasks. Builds compiled with the optional `tokio-console` feature can add the console subscriber as a layer without replacing text or JSON logging. Runtime activation additionally requires `nx run --tokio-console`.

Log level resolution order:
1. `--log-level` CLI flag
2. `NX_LOG_LEVEL` env var
3. `[observability].log_level` in TOML
4. `--verbose` flag → forces `debug`
5. Default → `info`

Valid levels: `trace`, `debug`, `info`, `warn`, `error`. Any other value is rejected.

Log format: `text` (default, human-readable) or `json` (structured, for log aggregators).

---

## Config file template

`CONFIG_TEMPLATE` is a `const &str` embedded in the binary.
`nx config init` writes it to disk via `init_config_file(path, force)`.

The template includes every section with sane defaults and comments.
It is the canonical reference for what the file format supports.

To add a new TOML field, add it to the template and to the corresponding `*FileConfig` struct.

---

## `render_effective_toml`

`EffectiveRunConfig::render_effective_toml()` builds a TOML string from the resolved config.
It is used by `nx config show --effective`.

It reconstructs all sections manually (not via serde serialization) to control output order
and include computed values like serialization format, TLS state, and limit defaults.

---

## How to add a new flag (developer guide)

1. **Add the field** to `Cli::Run` in `main.rs` with a `#[arg(...)]` annotation.
2. **Add it to `RunCliOptions`** in `config.rs`.
3. **Add the env var** to `EnvRunConfig` and `EnvRunConfig::from_env()` if it has one.
4. **Add the TOML field** to the appropriate `*FileConfig` struct if it belongs in the file.
5. **Wire the precedence** in `EffectiveRunConfig::resolve_with_env`: CLI → env → file → default.
6. **Add a validator** if the field has constraints (e.g. requires another field, must be non-zero).
7. **Add it to `render_effective_toml`** if it should appear in `nx config show --effective`.
8. **Add it to `CONFIG_TEMPLATE`** if it has a TOML representation.
9. **Write tests** in the `#[cfg(test)]` block: clap parsing, precedence, validation.

---

## Test coverage

The `#[cfg(test)]` block in `main.rs` covers:

| Module | What it tests |
|---|---|
| `duration_parser` | valid and invalid duration strings, zero rejection |
| `byte_size_parser` | MiB/KiB/bytes parsing, zero rejection |
| `file_config` | TOML parsing for all sections, precedence CLI > env > file, limit application, observability config |
| `validate_tls` | all valid and invalid TLS flag combinations |
| `validate_settle` | settle with/without sync |
| `validate_wait_before_run` | wait with/without sync |
| `validate_print_counter` | all print-CRDT flags with/without sync |
| `build_tls` | TLS config construction, allowlist dedup/trim |
| `build_sync` | sync enabled/disabled, listen-only, peer-without-listen error |
| `clap_parsing` | every flag round-trip through clap, regression guards (e.g. `--sync-prefix` removed) |

To run only the cli tests:

```bash
cargo test -p nx-cli
```

---

## Related

Use this page together with the user-facing CLI and config docs:

- [CLI reference](/numax/reference/cli/) - flags and subcommands exposed by `nx`
- [Configuration](/numax/reference/config/) - TOML and environment variable reference
- [nx-core crate](/numax/reference/crates/nx-core/) - the runtime layer `nx-cli` calls into
- [Crates overview](/numax/reference/crates/) - where `nx-cli` fits in the dependency graph
