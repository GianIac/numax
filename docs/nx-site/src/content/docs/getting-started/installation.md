---
title: Installation
description: Install Numax on Linux, macOS, Windows or with Cargo.
---

Numax installs the `nx` CLI.

Download a prebuilt binary from the [latest published release](https://github.com/GianIac/numax/releases/latest) or [build/install from source](#install-from-source) with Cargo. A checkout can include features that are not in the published binaries yet.

The commands below resolve the release tag once and use it for both the
archive and its checksums. To reproduce a specific installation, set
`VERSION` (PowerShell: `$Version`) to the exact tag, including the `v`
prefix, instead of looking it up. See [Verify a release](#verify-a-release)
to authenticate the checksum manifest with Cosign.

Package-manager installs such as Homebrew, winget and crates.io are not available yet.

---

## Requirements

For the prebuilt CLI:

- Linux, macOS or Windows;
- a terminal;
- `curl` or a browser to download the release asset.

For building modules and examples:

- [Rust](https://rustup.rs/);
- the `wasm32-unknown-unknown` target.

```bash
rustup target add wasm32-unknown-unknown
```

---

## Linux and macOS

In Bash, select the release once before running the commands for your platform:

```bash
LATEST_URL="$(curl -fsSL -o /dev/null -w '%{url_effective}' \
  https://github.com/GianIac/numax/releases/latest)" &&
VERSION="${LATEST_URL##*/}"
```

### Linux

Use the Linux x86_64 musl build. For ARM64, change `TARGET` to
`aarch64-unknown-linux-musl` before running the block.

```bash
TARGET=x86_64-unknown-linux-musl
ARCHIVE="numax-${VERSION:?Select a release first}-${TARGET}.tar.gz"

curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/${ARCHIVE}" &&
curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/SHA256SUMS" &&
grep -F "  ${ARCHIVE}" SHA256SUMS | sha256sum -c - &&
tar -xzf "${ARCHIVE}" &&
sudo install -m 755 "numax-${VERSION}-${TARGET}/nx" /usr/local/bin/nx &&
nx --version
```

### macOS

Use the Apple Silicon build. For Intel Macs, change `TARGET` to
`x86_64-apple-darwin` before running the block.

```bash
TARGET=aarch64-apple-darwin
ARCHIVE="numax-${VERSION:?Select a release first}-${TARGET}.tar.gz"

curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/${ARCHIVE}" &&
curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/SHA256SUMS" &&
grep -F "  ${ARCHIVE}" SHA256SUMS | shasum -a 256 -c - &&
tar -xzf "${ARCHIVE}" &&
sudo install -m 755 "numax-${VERSION}-${TARGET}/nx" /usr/local/bin/nx &&
nx --version
```

---

## Windows

Open PowerShell:

```powershell
$Version = (Invoke-RestMethod -ErrorAction Stop -Uri "https://api.github.com/repos/GianIac/numax/releases/latest").tag_name
if (-not $Version) { throw "No release tag returned" }
$Target = "x86_64-pc-windows-msvc"
$Archive = "numax-$Version-$Target.zip"
$Base = "https://github.com/GianIac/numax/releases/download/$Version"
$InstallDir = "$env:USERPROFILE\.numax\bin"

Invoke-WebRequest "$Base/$Archive" -OutFile $Archive -ErrorAction Stop
Invoke-WebRequest "$Base/SHA256SUMS" -OutFile "SHA256SUMS" -ErrorAction Stop

$Expected = ((Select-String -Path "SHA256SUMS" -Pattern ("  " + [regex]::Escape($Archive) + "$")).Line -split "\s+")[0].ToLower()
$Actual = (Get-FileHash $Archive -Algorithm SHA256).Hash.ToLower()
if ($Actual -ne $Expected) { throw "Checksum mismatch for $Archive" }

Expand-Archive $Archive -DestinationPath . -Force
New-Item -ItemType Directory -Force $InstallDir | Out-Null
Copy-Item "numax-$Version-$Target\nx.exe" "$InstallDir\nx.exe" -Force

[Environment]::SetEnvironmentVariable(
  "Path",
  [Environment]::GetEnvironmentVariable("Path", "User") + ";$InstallDir",
  "User"
)

& "$InstallDir\nx.exe" --version
```

Open a new terminal after changing `Path`.

---

## Install from source

This is the most reliable path while Numax is still early.

```bash
git clone https://github.com/GianIac/numax
cd numax
cargo install --path crates/nx-cli --locked

nx --version
```

If you only want to build the binary in the repository:

```bash
git clone https://github.com/GianIac/numax
cd numax
cargo build --release -p nx-cli --locked

./target/release/nx --version
```

---

## Build WASM modules

The CLI runs `.wasm` modules. To compile Rust guest modules, install the WASM target:

```bash
rustup target add wasm32-unknown-unknown
```

Then build an example:

```bash
cd examples/distributed_counter
cargo build --release --target wasm32-unknown-unknown
```

The generated module is:

```text
examples/distributed_counter/target/wasm32-unknown-unknown/release/distributed_counter.wasm
```

---

## Verify the install

Check the CLI:

```bash
nx --version
nx config init --output numax.toml
nx config validate --config numax.toml
```

Run a module:

```bash
nx run path/to/module.wasm --datastore-path ./nx-data
```

Enable sync by adding a listen address:

```bash
nx run path/to/module.wasm \
  --listen 0.0.0.0:9000 \
  --peer 127.0.0.1:9001 \
  --datastore-path ./node-a
```
---

## Verify a release

The release workflow signs `SHA256SUMS` with Sigstore Cosign. The manifest
covers every binary archive and target-specific CycloneDX SBOM published with
the release.

Install [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/),
then [select a release](#linux-and-macos) and verify the workflow identity
before checking an artifact. This example uses Linux x86_64:

```bash
TARGET=x86_64-unknown-linux-musl
ARCHIVE="numax-${VERSION:?Select a release first}-${TARGET}.tar.gz"
IDENTITY="https://github.com/GianIac/numax/.github/workflows/release.yml@refs/tags/${VERSION}"

curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/${ARCHIVE}" &&
curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/SHA256SUMS" &&
curl -fLO "https://github.com/GianIac/numax/releases/download/${VERSION}/SHA256SUMS.sigstore.json" &&
cosign verify-blob \
  --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "${IDENTITY}" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS &&
grep -F "  ${ARCHIVE}" SHA256SUMS | sha256sum -c -
```

---

## Related

- [Quickstart: 5 Minutes](/numax/getting-started/quickstart-5-min/) - run two synced nodes
- [Your First Module](/numax/getting-started/your-first-module/) - build a guest module
- [CLI reference](/numax/reference/cli/) - all `nx` commands and flags
