#!/usr/bin/env bash
# Release-time downstream consumer compatibility check for heliosdb-proxy.
#
# Validates compatibility against:
#   1. HeliosDB-Lite (when present locally at $HDB/Lite or $HDB/HeliosDB-Lite,
#      unless REQUIRE_LITE=1 / --require-lite makes a missing checkout a failure).
#   2. Published OADS repos under HeliosDatabase/:
#      - open-agent-data-standards (workspace check; no heliosdb-proxy dep)
#      - spectx                    (crates.io dep patched to this checkout)
#      - trusttags                 (crates.io dep patched to this checkout)
#      - agent-data-tools          (crates.io dep patched to this checkout)
#
# USAGE
#   scripts/release/downstream-check.sh [OPTIONS]
#
# OPTIONS
#   --apply         Rewrite exact (=X.Y.Z) pins in local consumer Cargo.toml files
#                   to =<proxy-version> (commit the update in each consumer repo).
#   --dry-run       Inspect pins and print the validation plan without running
#                   cargo or cloning from GitHub.
#   --skip-oads     Skip OADS repository checks.
#   --require-lite  Fail if HeliosDB-Lite is not present locally.
#   -h, --help      Show this help text and exit.
#
# ENV
#   CONSUMERS     Local consumers (default: "Lite:ha-proxy"; space-separated "<dir>:<feature>").
#   OADS_REPOS    Published OADS repos (default: "open-agent-data-standards spectx trusttags agent-data-tools").
#   OADS_ORG      GitHub org for OADS repos (default: "HeliosDatabase").
#   OADS_FETCH    1 to shallow-clone missing OADS repos from GitHub (default: 1; ignored on --dry-run).
#   CHECK_OADS    1 to validate OADS repos, 0 to skip (default: 1).
#   REQUIRE_LITE  1 to fail when a local consumer directory is missing (default: 0).
#   HDB           Parent directory searched for local sibling repos (default: parent of this repo).
#   LOCK          Fleet build lock (NO_LOCK=1 to skip).
#   MEM           systemd-run scope MemoryMax (default: 24G).
#
# EXIT: 0 when all checked consumers pass (missing optional local Lite is skipped
#       and reported clearly); non-zero on any pin mismatch, clone failure, or build failure.
set -uo pipefail

HERE="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=scripts/lib/temp.sh
. "$HERE/scripts/lib/temp.sh"
trap hdb_cleanup_tmp EXIT INT TERM
LOG_DIR="$(hdb_mktemp_dir)"
HDB="${HDB:-$(dirname "$HERE")}"
CONSUMERS="${CONSUMERS:-Lite:ha-proxy}"
OADS_REPOS="${OADS_REPOS:-open-agent-data-standards spectx trusttags agent-data-tools}"
OADS_ORG="${OADS_ORG:-HeliosDatabase}"
OADS_FETCH="${OADS_FETCH:-1}"
CHECK_OADS="${CHECK_OADS:-1}"
REQUIRE_LITE="${REQUIRE_LITE:-0}"
LOCK="${LOCK:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/coordination/build.lock}"
MEM="${MEM:-24G}"
MODE=check

usage() {
  sed -n '2,37p' "$0" | sed 's/^# \{0,1\}//'
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --apply) MODE=apply; shift ;;
    --dry-run) MODE=dry; shift ;;
    --skip-oads) CHECK_OADS=0; shift ;;
    --require-lite) REQUIRE_LITE=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "usage: $0 [--apply|--dry-run] [--skip-oads] [--require-lite] [--help]" >&2; exit 2 ;;
  esac
done

fail() { echo "DOWNSTREAM: FAIL — $*" >&2; exit 1; }

VERSION="$(grep -m1 '^version[[:space:]]*=' "$HERE/Cargo.toml" | sed 's/.*"\(.*\)".*/\1/')"
[ -n "$VERSION" ] || fail "cannot read version from $HERE/Cargo.toml"
echo "DOWNSTREAM: heliosdb-proxy $VERSION at $HERE (mode: $MODE)"

# Wrap heavy cargo work in the fleet lock + bounded scope (CLAUDE.md resource rule).
run_bounded() {
  if [ -n "${NO_LOCK:-}" ]; then "$@"; return; fi
  flock "$LOCK" systemd-run --user --scope --collect -q \
    -p "MemoryMax=$MEM" -p MemorySwapMax=0 "$@"
}

# Extract heliosdb-proxy dependency metadata from a Cargo.toml file.
# Prints three tab-separated fields: <found:0|1>\t<version_req>\t<source_kind:path|git|registry|none>\t<source_val>
inspect_dep() {
  python3 - "$1" <<'PY'
import re, sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as fh:
    text = fh.read()

m = re.search(r'(?m)^\s*heliosdb-proxy\s*=\s*(.+)$', text)
if not m:
    print("0\t\tnone\t")
    sys.exit(0)

rhs = m.group(1).strip()
short = re.match(r'^"([^"]*)"', rhs)
if short:
    print(f"1\t{short.group(1)}\tregistry\t")
    sys.exit(0)

vm = re.search(r'version\s*=\s*"([^"]*)"', rhs)
ver = vm.group(1) if vm else ""
pm = re.search(r'path\s*=\s*"([^"]*)"', rhs)
gm = re.search(r'git\s*=\s*"([^"]*)"', rhs)
if pm:
    print(f"1\t{ver}\tpath\t{pm.group(1)}")
elif gm:
    print(f"1\t{ver}\tgit\t{gm.group(1)}")
else:
    print(f"1\t{ver}\tregistry\t")
PY
}

# Check whether a Cargo version requirement matches the candidate Proxy version.
# Prints: exact-match | exact-mismatch | compat | incompat | none | unknown
check_pin_compat() {
  python3 - "$1" "$2" <<'PY'
import re, sys

req, cur = sys.argv[1].strip(), sys.argv[2].strip()
if not req:
    print("none")
    sys.exit(0)

def parse_ver(s):
    core = s.split("+", 1)[0]
    m = re.match(r'^(\d+)(?:\.(\d+))?(?:\.(\d+))?(?:-(.+))?$', core)
    if not m:
        return None
    return (
        int(m.group(1)),
        int(m.group(2) or 0),
        int(m.group(3) or 0),
        m.group(4) or "",
    )

def cmp_base(a, b):
    return (a[:3] > b[:3]) - (a[:3] < b[:3])

cv = parse_ver(cur)
if cv is None:
    print("unknown")
    sys.exit(0)

if req == "*":
    print("compat")
    sys.exit(0)

if req.startswith("="):
    rv = parse_ver(req[1:].strip())
    if rv is None:
        print("unknown")
    elif cv == rv:
        print("exact-match")
    else:
        print("exact-mismatch")
    sys.exit(0)

if req.startswith("~"):
    rv = parse_ver(req[1:].strip())
    if rv is None:
        print("unknown")
    elif cv[0] == rv[0] and cv[1] == rv[1] and cmp_base(cv, rv) >= 0:
        print("compat")
    else:
        print("incompat")
    sys.exit(0)

caret = req[1:].strip() if req.startswith("^") else req
if re.match(r'^\d+(\.\d+){0,2}(-[0-9A-Za-z.-]+)?$', caret):
    rv = parse_ver(caret)
    if rv is None:
        print("unknown")
    elif rv[0] > 0:
        print("compat" if (cv[0] == rv[0] and cmp_base(cv, rv) >= 0) else "incompat")
    elif rv[1] > 0:
        print("compat" if (cv[0] == 0 and cv[1] == rv[1] and cmp_base(cv, rv) >= 0) else "incompat")
    else:
        print("compat" if cv == rv else "incompat")
    sys.exit(0)

print("unknown")
PY
}

resolve_local_dir() {
  local name="$1"
  if [ -f "$HDB/$name/Cargo.toml" ]; then
    printf '%s\n' "$HDB/$name"
    return 0
  fi
  if [ "$name" = "Lite" ] && [ -f "$HDB/HeliosDB-Lite/Cargo.toml" ]; then
    printf '%s\n' "$HDB/HeliosDB-Lite"
    return 0
  fi
  return 1
}

rewrite_exact_pin() {
  local manifest="$1"
  local new_ver="$2"
  sed -i -E "s|(heliosdb-proxy[[:space:]]*=.*version[[:space:]]*=[[:space:]]*\")[^\"]*(\")|\1=${new_ver}\2|" "$manifest"
}

run_cargo_check_with_retry() {
  local workdir="$1"
  local log="$2"
  shift 2
  if ! (cd "$workdir" && run_bounded cargo check --locked "$@") >"$log" 2>&1; then
    # --locked fails when Cargo.lock must update for the candidate version; retry once unlocked.
    if grep -q -- '--locked' "$log" && (cd "$workdir" && run_bounded cargo check "$@") >"$log" 2>&1; then
      echo "resolved-unlocked"
      return 0
    fi
    return 1
  fi
  echo "resolved-locked"
  return 0
}

checked=()
skipped=()
status=0

# 1. Local sibling consumers (e.g. HeliosDB-Lite)
for spec in $CONSUMERS; do
  name="${spec%%:*}"
  feature="${spec#*:}"
  if ! dir="$(resolve_local_dir "$name")"; then
    if [ "$REQUIRE_LITE" -eq 1 ]; then
      echo "DOWNSTREAM: FAIL — consumer $name has no Cargo.toml under $HDB (REQUIRE_LITE=1)"
      status=1
    else
      echo "DOWNSTREAM: $name — SKIP (not present locally under $HDB)"
      skipped+=("$name")
    fi
    continue
  fi

  manifest="$dir/Cargo.toml"
  IFS=$'\t' read -r found pin src_kind src_val < <(inspect_dep "$manifest")
  if [ "$found" != "1" ]; then
    echo "DOWNSTREAM: $name — no heliosdb-proxy dependency in its root manifest (nothing to check)"
    skipped+=("$name")
    continue
  fi

  compat="$(check_pin_compat "$pin" "$VERSION")"
  extra=""
  if [ "$src_kind" = "path" ]; then
    extra=", path: $src_val"
  fi
  echo "DOWNSTREAM: $name pins '${pin:-<none>}' [$compat] (feature: $feature${extra})"

  case "$compat" in
    exact-mismatch|incompat)
      if [ "$MODE" = "apply" ]; then
        rewrite_exact_pin "$manifest" "$VERSION"
        echo "DOWNSTREAM: $name pin rewritten to =$VERSION (commit this in $name)"
      else
        echo "DOWNSTREAM: FAIL — $name pin '$pin' is incompatible with Proxy $VERSION (rerun with --apply for exact pins)"
        status=1
        continue
      fi
      ;;
    unknown)
      echo "DOWNSTREAM: WARN — could not classify version requirement '$pin' for $name; proceeding to cargo check"
      ;;
  esac

  if [ "$MODE" = "dry" ]; then
    echo "DOWNSTREAM: $name — dry run, skipping cargo check --features $feature"
    checked+=("$name")
    continue
  fi

  log="$LOG_DIR/downstream-$name.log"
  echo "DOWNSTREAM: $name — cargo check --features $feature (log: $log)"
  if outcome="$(run_cargo_check_with_retry "$dir" "$log" --features "$feature")"; then
    if [ "$outcome" = "resolved-unlocked" ]; then
      echo "DOWNSTREAM: $name — PASS (resolved with a lockfile update; commit Cargo.lock in $name)"
    else
      echo "DOWNSTREAM: $name — PASS"
    fi
    checked+=("$name")
  else
    echo "DOWNSTREAM: FAIL — $name does not compile --features $feature against $VERSION. Last 25 lines:"
    tail -25 "$log" | sed 's/^/    /'
    status=1
  fi
done

# 2. Published OADS repositories (open-agent-data-standards, spectx, trusttags, agent-data-tools)
if [ "$CHECK_OADS" -eq 1 ]; then
  repos_dir="$LOG_DIR/oads-repos"
  mkdir -p "$repos_dir"

  for repo in $OADS_REPOS; do
    repo_url="https://github.com/${OADS_ORG}/${repo}.git"
    local_dir=""
    if local_dir="$(resolve_local_dir "$repo")"; then
      source_desc="local ($local_dir)"
      inspect_dir="$local_dir"
    else
      source_desc="remote ($repo_url)"
      inspect_dir=""
    fi

    if [ "$MODE" = "dry" ]; then
      if [ -n "$inspect_dir" ]; then
        IFS=$'\t' read -r found pin src_kind src_val < <(inspect_dep "$inspect_dir/Cargo.toml")
        if [ "$found" = "1" ]; then
          compat="$(check_pin_compat "$pin" "$VERSION")"
          echo "DOWNSTREAM: oads/$repo [$source_desc] pins '${pin:-<none>}' [$compat] via $src_kind — dry run, would check patched against $HERE"
          if [ "$compat" = "exact-mismatch" ] || [ "$compat" = "incompat" ]; then
            echo "DOWNSTREAM: FAIL — oads/$repo pin '$pin' is incompatible with Proxy $VERSION"
            status=1
            continue
          fi
        else
          echo "DOWNSTREAM: oads/$repo [$source_desc] — no heliosdb-proxy dep (spec/core workspace); dry run, would run cargo check --workspace"
        fi
        checked+=("oads/$repo")
      else
        if [ "$OADS_FETCH" -eq 1 ]; then
          echo "DOWNSTREAM: oads/$repo [$source_desc] — dry run, would shallow-clone and check against $HERE"
          checked+=("oads/$repo")
        else
          echo "DOWNSTREAM: oads/$repo — SKIP (not present locally and OADS_FETCH=0)"
          skipped+=("oads/$repo")
        fi
      fi
      continue
    fi

    work_dir="$repos_dir/$repo"
    if [ -n "$local_dir" ]; then
      # Clone shared into a disposable directory so sibling checkouts and Cargo.lock are never mutated.
      if ! git clone --quiet --shared "$local_dir" "$work_dir" >"$LOG_DIR/clone-$repo.log" 2>&1; then
        echo "DOWNSTREAM: FAIL — could not stage local repo $local_dir"
        tail -15 "$LOG_DIR/clone-$repo.log" | sed 's/^/    /'
        status=1
        continue
      fi
    elif [ "$OADS_FETCH" -eq 1 ]; then
      if ! git clone --quiet --depth 1 "$repo_url" "$work_dir" >"$LOG_DIR/clone-$repo.log" 2>&1; then
        echo "DOWNSTREAM: FAIL — could not clone $repo_url"
        tail -15 "$LOG_DIR/clone-$repo.log" | sed 's/^/    /'
        status=1
        continue
      fi
    else
      echo "DOWNSTREAM: oads/$repo — SKIP (not present locally and OADS_FETCH=0)"
      skipped+=("oads/$repo")
      continue
    fi

    if [ ! -f "$work_dir/Cargo.toml" ]; then
      echo "DOWNSTREAM: FAIL — oads/$repo has no Cargo.toml at $work_dir"
      status=1
      continue
    fi

    IFS=$'\t' read -r found pin src_kind src_val < <(inspect_dep "$work_dir/Cargo.toml")
    log="$LOG_DIR/downstream-oads-$repo.log"

    if [ "$found" != "1" ]; then
      echo "DOWNSTREAM: oads/$repo [$source_desc] — cargo check --workspace (log: $log)"
      if outcome="$(run_cargo_check_with_retry "$work_dir" "$log" --workspace)"; then
        echo "DOWNSTREAM: oads/$repo — PASS ($outcome)"
        checked+=("oads/$repo")
      else
        echo "DOWNSTREAM: FAIL — oads/$repo workspace check failed. Last 25 lines:"
        tail -25 "$log" | sed 's/^/    /'
        status=1
      fi
      continue
    fi

    compat="$(check_pin_compat "$pin" "$VERSION")"
    echo "DOWNSTREAM: oads/$repo [$source_desc] pins '${pin:-<none>}' [$compat] via $src_kind"
    if [ "$compat" = "exact-mismatch" ] || [ "$compat" = "incompat" ]; then
      if [ "$MODE" = "apply" ] && [ -n "$local_dir" ] && [ "$compat" = "exact-mismatch" ]; then
        rewrite_exact_pin "$local_dir/Cargo.toml" "$VERSION"
        rewrite_exact_pin "$work_dir/Cargo.toml" "$VERSION"
        echo "DOWNSTREAM: oads/$repo pin rewritten to =$VERSION (commit this in $local_dir)"
      else
        echo "DOWNSTREAM: FAIL — oads/$repo pin '$pin' is incompatible with Proxy $VERSION"
        status=1
        continue
      fi
    fi

    patch_cfg=""
    if [ "$src_kind" = "registry" ]; then
      patch_cfg="patch.crates-io.heliosdb-proxy.path=\"${HERE}\""
    elif [ "$src_kind" = "git" ]; then
      patch_cfg="patch.\"${src_val}\".heliosdb-proxy.path=\"${HERE}\""
    fi

    if [ -n "$patch_cfg" ]; then
      echo "DOWNSTREAM: oads/$repo — cargo check patched against $HERE (log: $log)"
      if outcome="$(run_cargo_check_with_retry "$work_dir" "$log" --config "$patch_cfg")"; then
        echo "DOWNSTREAM: oads/$repo — PASS ($outcome)"
        checked+=("oads/$repo")
      else
        echo "DOWNSTREAM: FAIL — oads/$repo does not compile against Proxy $VERSION. Last 25 lines:"
        tail -25 "$log" | sed 's/^/    /'
        status=1
      fi
    else
      echo "DOWNSTREAM: oads/$repo — cargo check (path dep: $src_val; log: $log)"
      if outcome="$(run_cargo_check_with_retry "$work_dir" "$log")"; then
        echo "DOWNSTREAM: oads/$repo — PASS ($outcome)"
        checked+=("oads/$repo")
      else
        echo "DOWNSTREAM: FAIL — oads/$repo failed cargo check. Last 25 lines:"
        tail -25 "$log" | sed 's/^/    /'
        status=1
      fi
    fi
  done
fi

checked_str="${checked[*]:-none}"
skipped_str="${skipped[*]:-none}"
if [ "$status" -eq 0 ]; then
  if [ "$MODE" = "dry" ]; then
    echo "DOWNSTREAM: dry run — PASS (checked: ${checked_str}; skipped: ${skipped_str}; nothing compiled)"
  else
    echo "DOWNSTREAM: PASS — compatible with $VERSION (checked: ${checked_str}; skipped: ${skipped_str})"
  fi
fi
exit "$status"
