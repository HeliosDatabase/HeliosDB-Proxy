#!/usr/bin/env bash
# Private temporary directory helpers for test, gate, and regression scripts.
# Source this file near the top of a script to enforce umask 077, export a
# mode-0700 TMPDIR under the user's home/runtime directory, and register
# per-run scratch directories for trap cleanup.

umask 077

_hdb_is_shared_tmp() {
  case "$1" in
    ""|/tmp|/tmp/*|/dev/shm|/dev/shm/*) return 0 ;;
    *) return 1 ;;
  esac
}

_hdb_resolve_priv_tmp() {
  local cand=""
  if ! _hdb_is_shared_tmp "${HDB_TEST_TMPDIR:-}"; then
    cand="$HDB_TEST_TMPDIR"
  elif [ -n "${XDG_RUNTIME_DIR:-}" ] && ! _hdb_is_shared_tmp "$XDG_RUNTIME_DIR"; then
    cand="$XDG_RUNTIME_DIR/t"
  elif [ -n "${HOME:-}" ] && ! _hdb_is_shared_tmp "$HOME"; then
    cand="$HOME/.cache/wt-tmp"
  else
    cand="$(pwd)/.wt-tmp"
  fi
  printf '%s\n' "$cand"
}

HDB_PRIV_TMP="$(_hdb_resolve_priv_tmp)"
mkdir -p -m 700 "$HDB_PRIV_TMP"
chmod 700 "$HDB_PRIV_TMP"
export HDB_PRIV_TMP
export HDB_TEST_TMPDIR="$HDB_PRIV_TMP"
export TMPDIR="$HDB_PRIV_TMP"

if [ "${_HDB_TEMP_SH_PID:-}" != "$$" ]; then
  _HDB_TEMP_SH_PID="$$"
  _HDB_TMP_DIRS=()
  _HDB_TMP_LIST="$HDB_PRIV_TMP/.cleanup-$$.list"
  : > "$_HDB_TMP_LIST"
  chmod 600 "$_HDB_TMP_LIST"
fi

hdb_ensure_private_dir() {
  local d="$1"
  mkdir -p -m 700 "$d"
  chmod 700 "$d"
}

hdb_mktemp_dir() {
  local prefix="${1:-w-}"
  local d
  d="$(mktemp -d "${HDB_PRIV_TMP}/${prefix}XXXXXX")"
  chmod 700 "$d"
  _HDB_TMP_DIRS+=("$d")
  if [ -n "${_HDB_TMP_LIST:-}" ]; then
    printf '%s\n' "$d" >> "$_HDB_TMP_LIST"
  fi
  printf '%s\n' "$d"
}

hdb_cleanup_tmp() {
  local d
  for d in "${_HDB_TMP_DIRS[@]+"${_HDB_TMP_DIRS[@]}"}"; do
    if [ -n "$d" ]; then
      rm -rf -- "$d" 2>/dev/null || true
    fi
  done
  _HDB_TMP_DIRS=()
  if [ -n "${_HDB_TMP_LIST:-}" ] && [ -f "$_HDB_TMP_LIST" ]; then
    while IFS= read -r d; do
      if [ -n "$d" ]; then
        rm -rf -- "$d" 2>/dev/null || true
      fi
    done < "$_HDB_TMP_LIST"
    rm -f -- "$_HDB_TMP_LIST" 2>/dev/null || true
  fi
}
