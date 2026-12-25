# heliosdb-proxy (Node.js launcher)

Zero-dependency Node.js launcher for [HeliosProxy](https://github.com/HeliosDatabase/HeliosDB-Proxy).

On first run, it detects your OS and CPU architecture, downloads the matching
GitHub Release tarball and its `.sha256` checksum over HTTPS, verifies the
SHA-256 digest before extraction, caches the binary atomically in your user
cache directory, and spawns `heliosdb-proxy` with all CLI arguments, stdio,
signals, and exit code forwarded.

## Usage

**This package is not published on the npm registry yet.** Do not run
`npx heliosdb-proxy`: any package of that name on the registry is not ours. The
HeliosProxy release notes will announce it when it is published. Until then, run
the launcher from a checkout:

```bash
git clone https://github.com/HeliosDatabase/HeliosDB-Proxy.git
cd HeliosDB-Proxy
node packaging/npm/bin/heliosdb-proxy.js --version
node packaging/npm/bin/heliosdb-proxy.js -c proxy.toml
node packaging/npm/bin/heliosdb-proxy.js check --strict -c proxy.toml
```

Requires Node.js >= 18 and system `tar`.

## Signals

The launcher passes `SIGINT`, `SIGTERM`, `SIGHUP` (configuration reload), and
`SIGUSR2` (drain for a binary handoff) on to the proxy for as long as it runs. A
Ctrl-C in a terminal reaches the proxy directly and is not sent a second time,
because the proxy drains on the first `SIGINT` or `SIGTERM` and exits at once on
the second. For the same reason, a `SIGINT` sent only to a launcher in the
foreground of a terminal is taken for a Ctrl-C; send it `SIGTERM` instead.

By default, systemd sends `SIGTERM` to the launcher and to the proxy, which makes
two. Set `KillMode=mixed` in the unit so that only the launcher gets it.

## Supported Platforms

| OS | Architecture | Release Artifact |
| --- | --- | --- |
| Linux (glibc 2.28 or newer) | `x64` | `heliosdb-proxy-linux-x86_64.tar.gz` |
| Linux (glibc 2.28 or newer) | `arm64` | `heliosdb-proxy-linux-aarch64.tar.gz` |
| macOS | `x64` | `heliosdb-proxy-macos-x86_64.tar.gz` |
| macOS | `arm64` | `heliosdb-proxy-macos-aarch64.tar.gz` |

musl (for example Alpine Linux) is not supported. The launcher checks this before it
downloads anything.

## Cache Location

- **Linux:** `${XDG_CACHE_HOME:-~/.cache}/heliosdb-proxy/<repository>/<tag>/<artifact>/heliosdb-proxy`
- **macOS:** `~/Library/Caches/heliosdb-proxy/<repository>/<tag>/<artifact>/heliosdb-proxy`

`<repository>` is the GitHub repository the binary came from, by default
`HeliosDatabase/HeliosDB-Proxy`.

## Environment Variables

- `HELIOS_PROXY_VERSION` — Override the release tag to download (e.g. `v3.5.0`, `3.5.0`, or `latest`; defaults to this package's version).
- `HELIOS_PROXY_CACHE_DIR` — Override the binary cache root directory.
- `HELIOS_PROXY_REPO` — Override the GitHub repository (default: `HeliosDatabase/HeliosDB-Proxy`).

## Security

- Zero npm runtime dependencies (`package.json` ships no `dependencies`).
- HTTPS-only downloads and redirects.
- Fail-closed SHA-256 verification against `<artifact>.tar.gz.sha256` prior to extraction and execution.
- Atomic rename into the user cache directory so concurrent invocations cannot observe partial binaries.

## License

Apache-2.0 — see [LICENSE](../../LICENSE).
