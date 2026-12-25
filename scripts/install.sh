#!/usr/bin/env bash
# SHA-256 verified installer for HeliosProxy prebuilt GitHub Release binaries.
#
# Usage:
#   scripts/install.sh [--version <tag>] [--prefix <dir>] [--dry-run] [--help]
#
# Examples:
#   scripts/install.sh
#   scripts/install.sh --version v3.5.0 --prefix "$HOME/.local"
#   scripts/install.sh --dry-run --version v3.5.0
set -euo pipefail

REPO="${HELIOS_PROXY_REPO:-HeliosDatabase/HeliosDB-Proxy}"
VERSION="latest"
PREFIX=""
DRY_RUN=0

usage() {
  cat <<'EOF'
Install HeliosProxy from verified GitHub Release tarballs.

Usage:
  install.sh [OPTIONS]

Options:
  --version <ver>   Release version to install (e.g. v3.5.0 or 3.5.0; default: latest)
  --prefix <dir>    Installation prefix; binary is placed in <dir>/bin/heliosdb-proxy
                    (default: /usr/local when running as root, otherwise ~/.local)
  --dry-run         Print detected platform, URLs, and install target without downloading
  -h, --help        Show this help message and exit

Environment:
  HELIOS_PROXY_REPO Override GitHub repository (default: HeliosDatabase/HeliosDB-Proxy)
EOF
}

fail() {
  printf 'install.sh: error: %s\n' "$*" >&2
  exit 1
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --version)
      [ "$#" -ge 2 ] || fail "--version requires a value"
      VERSION="$2"
      shift 2
      ;;
    --version=*)
      VERSION="${1#--version=}"
      shift
      ;;
    --prefix)
      [ "$#" -ge 2 ] || fail "--prefix requires a value"
      PREFIX="$2"
      shift 2
      ;;
    --prefix=*)
      PREFIX="${1#--prefix=}"
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'install.sh: error: unknown option: %s\n\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$PREFIX" ]; then
  if [ "$(id -u)" -eq 0 ]; then
    PREFIX="/usr/local"
  elif [ -n "${HOME:-}" ]; then
    PREFIX="${HOME}/.local"
  else
    fail "HOME is unset; specify --prefix <dir>"
  fi
fi

if [ "$VERSION" != "latest" ]; then
  if ! [[ "$VERSION" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
    fail "invalid version format: $VERSION (expected 'latest' or semver such as v3.5.0)"
  fi
  case "$VERSION" in
    v*) ;;
    *) VERSION="v${VERSION}" ;;
  esac
fi

detect_os() {
  local uname_s
  uname_s="$(uname -s)"
  case "$uname_s" in
    Linux) printf 'linux\n' ;;
    Darwin) printf 'macos\n' ;;
    *) fail "unsupported operating system: $uname_s (supported: Linux, macOS)" ;;
  esac
}

detect_arch() {
  local uname_m
  uname_m="$(uname -m)"
  case "$uname_m" in
    x86_64|amd64) printf 'x86_64\n' ;;
    aarch64|arm64) printf 'aarch64\n' ;;
    *) fail "unsupported CPU architecture: $uname_m (supported: x86_64, aarch64/arm64)" ;;
  esac
}

# The Linux binaries are linked against glibc: they do not start on musl or an older glibc.
check_libc() {
  local need="the Linux binaries need glibc 2.28 or newer" found
  found="$(getconf GNU_LIBC_VERSION 2>/dev/null || ldd --version 2>&1 || true)"
  if [[ "$found" =~ ^glibc\ ([0-9]+)\.([0-9]+) ]]; then
    if [ "${BASH_REMATCH[1]}" -lt 2 ] ||
      { [ "${BASH_REMATCH[1]}" -eq 2 ] && [ "${BASH_REMATCH[2]}" -lt 28 ]; }; then
      fail "${need}; this system has ${found}"
    fi
  elif [[ "$found" == *musl* ]]; then
    fail "${need}; musl is not supported"
  fi
}

OS="$(detect_os)"
ARCH="$(detect_arch)"
if [ "$OS" = "linux" ]; then
  check_libc
fi
ARTIFACT="heliosdb-proxy-${OS}-${ARCH}"
TARBALL="${ARTIFACT}.tar.gz"
CHECKSUM_FILE="${TARBALL}.sha256"

if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/${REPO}/releases/latest/download"
else
  BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
fi

TARBALL_URL="${BASE_URL}/${TARBALL}"
CHECKSUM_URL="${BASE_URL}/${CHECKSUM_FILE}"
BIN_DIR="${PREFIX%/}/bin"
DEST="${BIN_DIR}/heliosdb-proxy"

if [ "$DRY_RUN" -eq 1 ]; then
  printf 'OS:        %s\n' "$OS"
  printf 'Arch:      %s\n' "$ARCH"
  printf 'Version:   %s\n' "$VERSION"
  printf 'Artifact:  %s\n' "$TARBALL"
  printf 'Tarball:   %s\n' "$TARBALL_URL"
  printf 'Checksum:  %s\n' "$CHECKSUM_URL"
  printf 'Target:    %s\n' "$DEST"
  printf 'Action:    dry-run (no files downloaded or modified)\n'
  exit 0
fi

download() {
  local url="$1"
  local out="$2"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 --retry-delay 1 -o "$out" "$url"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$out" "$url"
  else
    fail "neither curl nor wget is available"
  fi
}

compute_sha256() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print tolower($1)}'
  else
    fail "neither sha256sum nor shasum is available for checksum verification"
  fi
}

TMP_DIR="$(mktemp -d)"
STAGED=""
cleanup() {
  if [ -n "$STAGED" ] && [ -e "$STAGED" ]; then
    rm -f -- "$STAGED" 2>/dev/null || true
  fi
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf -- "$TMP_DIR" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

printf 'Downloading %s\n' "$TARBALL_URL"
download "$TARBALL_URL" "${TMP_DIR}/${TARBALL}"

printf 'Downloading %s\n' "$CHECKSUM_URL"
download "$CHECKSUM_URL" "${TMP_DIR}/${CHECKSUM_FILE}"

EXPECTED="$(awk 'NF { print tolower($1); exit }' "${TMP_DIR}/${CHECKSUM_FILE}")"
if ! [[ "$EXPECTED" =~ ^[0-9a-f]{64}$ ]]; then
  fail "malformed SHA-256 checksum in ${CHECKSUM_FILE}"
fi

ACTUAL="$(compute_sha256 "${TMP_DIR}/${TARBALL}")"
if [ "$ACTUAL" != "$EXPECTED" ]; then
  fail "SHA-256 mismatch for ${TARBALL}: expected ${EXPECTED}, got ${ACTUAL}"
fi
printf 'Verified SHA-256: %s\n' "$ACTUAL"

tar -xzf "${TMP_DIR}/${TARBALL}" -C "$TMP_DIR"

EXTRACTED=""
if [ -f "${TMP_DIR}/${ARTIFACT}" ]; then
  EXTRACTED="${TMP_DIR}/${ARTIFACT}"
elif [ -f "${TMP_DIR}/heliosdb-proxy" ]; then
  EXTRACTED="${TMP_DIR}/heliosdb-proxy"
else
  fail "archive ${TARBALL} did not contain expected binary (${ARTIFACT} or heliosdb-proxy)"
fi

mkdir -p "$BIN_DIR"
STAGED="$(mktemp "${BIN_DIR}/.heliosdb-proxy.tmp.XXXXXX")"
cp "$EXTRACTED" "$STAGED"
chmod 0755 "$STAGED"
# Before it replaces an installed version, which stays in place if this one does not run.
INSTALLED_VERSION="$("$STAGED" --version 2>&1)" ||
  fail "the downloaded binary does not run on this system: ${INSTALLED_VERSION}"
mv -f "$STAGED" "$DEST"
STAGED=""

printf 'Installed %s to %s\n' "$INSTALLED_VERSION" "$DEST"
case ":${PATH:-}:" in
  *":${BIN_DIR}:"*) ;;
  *) printf 'Note: add %s to your PATH to invoke heliosdb-proxy directly.\n' "$BIN_DIR" ;;
esac
