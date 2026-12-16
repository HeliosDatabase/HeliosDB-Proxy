# Starter: Sandboxed Wasmtime Plugin Runtime

Demonstrates how to configure **HeliosProxy `v3.3.2`**'s sandboxed WebAssembly plugin engine (`wasmtime`) with memory limits (`memory_limit_mb`), wall-clock deadlines (`timeout_ms`), fuel metering (`fuel_limit`), hot reload (`POST /plugins/reload`), and optional Ed25519 signature verification (`trust_root`).

Ready-to-build plugin sources live in the companion repository [HeliosDB-Proxy-Plugins](https://github.com/HeliosDatabase/HeliosDB-Proxy-Plugins).

## 1. Validate Configuration Offline

```bash
# Run from the repository root:
heliosdb-proxy check --strict -c examples/starters/wasm-plugin-starter/proxy.toml

# Or from inside this starter directory:
cd examples/starters/wasm-plugin-starter
HELIOS_PLUGIN_DIR=./plugins heliosdb-proxy check --strict -c proxy.toml
```

## 2. Create, Pack, and Sign a Plugin (`helios-plugin` CLI)

Installing `heliosdb-proxy` from crates.io (or building from source) provides the `helios-plugin` CLI alongside `heliosdb-proxy`:

```bash
# Scaffold a plugin project outside this repository
helios-plugin new my-query-guard --dir ./my-plugins

# Generate Ed25519 signing keys for production trust_root enforcement
helios-plugin keygen --out-dir ./plugin-keys --name publisher

# Build your .wasm (wasm32-unknown-unknown), then pack + sign an OCI-style .tar.gz artefact
helios-plugin pack \
  --wasm ./my-query-guard.wasm \
  --manifest ./plugin-manifest.example.json \
  --sign-with ./plugin-keys/publisher.key \
  --output ./plugins/my-query-guard-0.1.0.tar.gz

# Verify signatures offline before rolling out
helios-plugin verify ./plugins/my-query-guard-0.1.0.tar.gz \
  --trust-root ./plugin-keys --require-signed-manifest
```

## 3. Start Stack & Reload Without Downtime

```bash
mkdir -p ./plugins
docker compose up -d

# Trigger immediate rescan or check active plugins
curl -s -X POST -H "Authorization: Bearer dev-admin-token" http://127.0.0.1:9090/plugins/reload | jq .
curl -s -H "Authorization: Bearer dev-admin-token" http://127.0.0.1:9090/capabilities | jq .
```

## Cleanup

```bash
docker compose down -v
```
