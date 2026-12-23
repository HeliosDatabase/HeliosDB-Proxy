# heliosdb-proxy (npx launcher)

Zero-dependency Node.js launcher for [HeliosProxy](https://github.com/HeliosDatabase/HeliosDB-Proxy).

On first run, it detects your OS and CPU architecture, downloads the matching
GitHub Release tarball and its `.sha256` checksum over HTTPS, verifies the
SHA-256 digest before extraction, caches the binary atomically in your user
cache directory, and spawns `heliosdb-proxy` with all CLI arguments, stdio,
signals, and exit code forwarded.

## Usage

```bash
npx heliosdb-proxy --version
npx heliosdb-proxy -c proxy.toml
npx heliosdb-proxy check --strict -c proxy.toml
```

Requires Node.js >= 18 and system `tar`.

## Supported Platforms

| OS | Architecture | Release Artifact |
| --- | --- | --- |
| Linux (`manylinux_2_28`, glibc <= 2.28) | `x64` | `heliosdb-proxy-linux-x86_64.tar.gz` |
| Linux (`manylinux_2_28`, glibc <= 2.28) | `arm64` | `heliosdb-proxy-linux-aarch64.tar.gz` |
| macOS | `x64` | `heliosdb-proxy-macos-x86_64.tar.gz` |
| macOS | `arm64` | `heliosdb-proxy-macos-aarch64.tar.gz` |

## Cache Location

- **Linux:** `${XDG_CACHE_HOME:-~/.cache}/heliosdb-proxy/<tag>/<artifact>/heliosdb-proxy`
- **macOS:** `~/Library/Caches/heliosdb-proxy/<tag>/<artifact>/heliosdb-proxy`

## Environment Variables

- `HELIOS_PROXY_VERSION` — Override the release tag to download (e.g. `v3.4.0`, `3.4.0`, or `latest`; defaults to this package's version).
- `HELIOS_PROXY_CACHE_DIR` — Override the binary cache root directory.
- `HELIOS_PROXY_REPO` — Override the GitHub repository (default: `HeliosDatabase/HeliosDB-Proxy`).

## Security

- Zero npm runtime dependencies (`package.json` ships no `dependencies`).
- HTTPS-only downloads and redirects.
- Fail-closed SHA-256 verification against `<artifact>.tar.gz.sha256` prior to extraction and execution.
- Atomic rename into the user cache directory so concurrent invocations cannot observe partial binaries.

## License

Apache-2.0 — see [LICENSE](../../LICENSE).
