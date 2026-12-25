#!/usr/bin/env bash
# Release-time downstream consumer compatibility check for heliosdb-proxy.
#
# Validates compatibility against:
#   1. HeliosDB-Lite (when present locally at $HDB/Lite or $HDB/HeliosDB-Lite,
#      unless REQUIRE_LITE=1 / --require-lite makes a missing checkout a failure).
#   2. Published OADS repos under HeliosDatabase/, taken from a local checkout in
#      $HDB or $HDB/satellites/agent-data when there is one, else cloned:
#      - open-agent-data-standards (workspace check; no heliosdb-proxy dep)
#      - spectx                    (crates.io dep patched to this checkout)
#      - trusttags                 (crates.io dep patched to this checkout)
#      - agent-data-tools          (crates.io dep patched to this checkout)
#
# Each consumer is compiled in a disposable clone of its committed state, against this
# checkout: a path dependency is pointed here, a crates.io or Git one is patched, also
# where it comes in through another dependency. Cargo ignores a patch while Cargo.lock
# names another version, so the clone's lock file is updated first. A consumer passes
# only if it compiles and `cargo metadata` then shows this checkout as the one
# heliosdb-proxy in its crate graph.
#
# USAGE
#   scripts/release/downstream-check.sh [OPTIONS]
#
# OPTIONS
#   --apply         Rewrite exact (=X.Y.Z) pins in local consumer Cargo.toml files
#                   to =<proxy-version> (commit the update in each consumer repo).
#                   Without it no sibling checkout is ever written to.
#   --dry-run       Inspect pins and print the validation plan without running
#                   cargo or cloning from GitHub.
#   --skip-oads     Skip OADS repository checks.
#   --require-lite  Fail if HeliosDB-Lite is not present locally.
#   -h, --help      Show this help text and exit.
#
# ENV
#   CONSUMERS     Local consumers (default: "Lite:ha-proxy"; space-separated "<dir>:<feature>";
#                 set but empty checks none).
#   OADS_REPOS    Published OADS repos (default: "open-agent-data-standards spectx trusttags agent-data-tools";
#                 set but empty checks none).
#   OADS_ORG      GitHub org for OADS repos (default: "HeliosDatabase").
#   OADS_FETCH    1 to shallow-clone missing OADS repos from GitHub (default: 1; ignored on --dry-run).
#   CHECK_OADS    1 to validate OADS repos, 0 to skip (default: 1).
#   REQUIRE_LITE  1 to fail when a local consumer directory is missing (default: 0).
#   HDB           Directory searched for local sibling repos (default: parent of this repo's main
#                 checkout, also when run from one of its linked worktrees).
#   LOCK          Fleet build lock (NO_LOCK=1 to skip).
#   MEM           systemd-run scope MemoryMax (default: 24G).
#   CARGO_TARGET_DIR  Build directory for all checks (default: one in each clone, deleted at exit).
#
# EXIT: 0 when all checked consumers pass (missing optional local Lite is skipped
#       and reported clearly); non-zero on any pin mismatch, clone failure, build
#       failure or use of another heliosdb-proxy, and when no consumer was checked at all.
set -uo pipefail

HERE="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=scripts/lib/temp.sh
. "$HERE/scripts/lib/temp.sh"
trap hdb_cleanup_tmp EXIT INT TERM
LOG_DIR="$(hdb_mktemp_dir)"

# The checkout sibling repositories sit next to: this one, or the main checkout
# when this is a linked worktree of it.
main_checkout() {
  local common
  if [ -f "$HERE/.git" ] &&
    common="$(git -C "$HERE" rev-parse --path-format=absolute --git-common-dir 2>/dev/null)" &&
    [ "${common##*/}" = .git ]; then
    dirname "$common"
  else
    printf '%s\n' "$HERE"
  fi
}

HDB="${HDB:-$(dirname "$(main_checkout)")}"
CONSUMERS="${CONSUMERS-Lite:ha-proxy}"
OADS_REPOS="${OADS_REPOS-open-agent-data-standards spectx trusttags agent-data-tools}"
OADS_ORG="${OADS_ORG:-HeliosDatabase}"
OADS_FETCH="${OADS_FETCH:-1}"
CHECK_OADS="${CHECK_OADS:-1}"
REQUIRE_LITE="${REQUIRE_LITE:-0}"
LOCK="${LOCK:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/coordination/build.lock}"
MEM="${MEM:-24G}"
MODE=check

# The comment block at the top of this file.
usage() {
  awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"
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

# Manifests are parsed with tomllib (Python 3.11+); the system python3 may be older than
# another one that is installed.
PYTHON=python3
for candidate in python3 python3.14 python3.13 python3.12 python3.11; do
  if "$candidate" -c 'import tomllib' 2>/dev/null; then PYTHON="$candidate"; break; fi
done

# Wrap heavy cargo work in the fleet lock + bounded scope (CLAUDE.md resource rule).
run_bounded() {
  if [ -n "${NO_LOCK:-}" ]; then "$@"; return; fi
  flock "$LOCK" systemd-run --user --scope --collect -q \
    -p "MemoryMax=$MEM" -p MemorySwapMax=0 "$@"
}

# Print every heliosdb-proxy dependency declared in a checkout's root manifest and in its
# workspace members, one per line: <manifest>, <version_req>, <path|git|registry>, <path or URL>.
# The separator is not a tab because `read` merges adjacent tabs and would drop empty fields.
inspect_deps() {
  "$PYTHON" - "$1" <<'PY'
import glob, os, re, sys

root = sys.argv[1]


def emit(manifest, spec):
    kind = next((key for key in ("path", "git") if key in spec), "registry")
    print(manifest, spec.get("version", ""), kind, spec.get(kind, ""), sep="\x1f")


try:
    import tomllib
except ImportError:
    # Without a TOML parser: the one-line form in the root manifest only.
    with open(os.path.join(root, "Cargo.toml"), encoding="utf-8") as fh:
        found = re.search(r'(?m)^\s*heliosdb-proxy\s*=\s*(.+)$', fh.read())
    if found:
        rhs = found.group(1).strip()
        short = re.match(r'"([^"]*)"', rhs)
        emit("Cargo.toml", {"version": short.group(1)} if short else
             dict(re.findall(r'\b(version|path|git)\s*=\s*"([^"]*)"', rhs)))
    sys.exit(0)


def load(manifest):
    with open(os.path.join(root, manifest), "rb") as fh:
        return tomllib.load(fh)


manifests = {"Cargo.toml": load("Cargo.toml")}
workspace = manifests["Cargo.toml"].get("workspace", {})
excluded = tuple(entry.rstrip("/") + "/" for entry in workspace.get("exclude", []))
for member in workspace.get("members", []):
    for path in sorted(glob.glob(os.path.join(root, member, "Cargo.toml"))):
        manifest = os.path.relpath(path, root)
        if manifest not in manifests and not manifest.startswith(excluded):
            manifests[manifest] = load(manifest)
for manifest, doc in manifests.items():
    for table in (doc, doc.get("workspace", {}), *doc.get("target", {}).values()):
        for section in ("dependencies", "dev-dependencies", "build-dependencies"):
            for name, spec in table.get(section, {}).items():
                spec = {"version": spec} if isinstance(spec, str) else spec
                # `workspace = true` repeats the declaration in the root manifest.
                if spec.get("package", name) == "heliosdb-proxy" and "workspace" not in spec:
                    emit(manifest, spec)
PY
}

# Set the exact version pin or the path of a manifest's heliosdb-proxy dependency:
# rewrite_dep <manifest> <version|path> <value>.
rewrite_dep() {
  "$PYTHON" - "$1" "$2" "$3" <<'PY'
import re, sys

manifest, key, value = sys.argv[1:]
if key == "version":
    # `version = "=1.2.3"` and the short form `heliosdb-proxy = "=1.2.3"`.
    old = re.compile(r'((?:\bversion|^\s*heliosdb-proxy)\s*=\s*)"=[^"]*"')
else:
    old = re.compile(r'(\bpath\s*=\s*)"[^"]*"')
lines, in_table = [], False
with open(manifest, encoding="utf-8", newline="") as fh:
    for line in fh:
        if line.lstrip().startswith("["):
            in_table = re.search(r'\.heliosdb-proxy\s*\]', line) is not None
        elif in_table or re.match(r'\s*heliosdb-proxy\s*[.=]', line) or \
                re.search(r'\bpackage\s*=\s*"heliosdb-proxy"', line):
            line = old.sub(lambda match: f'{match.group(1)}"{value}"', line)
        lines.append(line)
with open(manifest, "w", encoding="utf-8", newline="") as fh:
    fh.writelines(lines)
PY
}

# Pin <checkout>/<manifest> to this version; fails for a form rewrite_dep cannot edit.
apply_pin() {
  rewrite_dep "$1/$2" version "=$VERSION" &&
    inspect_deps "$1" | grep -F "$2"$'\x1f'"=$VERSION"$'\x1f' >/dev/null
}

# Check whether a Cargo version requirement matches the candidate Proxy version.
# Prints: exact-match | exact-mismatch | compat | incompat | none | unknown
check_pin_compat() {
  "$PYTHON" - "$1" "$2" <<'PY'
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
  local name="$1" base
  for base in "$HDB" "$HDB/satellites/agent-data"; do
    if [ -f "$base/$name/Cargo.toml" ]; then
      printf '%s\n' "$base/$name"
      return 0
    fi
  done
  if [ "$name" = "Lite" ] && [ -f "$HDB/HeliosDB-Lite/Cargo.toml" ]; then
    printf '%s\n' "$HDB/HeliosDB-Lite"
    return 0
  fi
  return 1
}

# Print every heliosdb-proxy in a Cargo.lock as "<version> <source>", with the source "path"
# for a local package. An unused patch has its own section there and is not in the graph.
locked_copies() {
  [ -f "$1" ] || return 0
  awk -F'"' '
    /^\[/ { package = ($0 == "[[package]]"); name = "" }
    package && $1 == "name = " { name = $2 }
    package && $1 == "version = " && name == "heliosdb-proxy" {
      version = $2
      if ((getline) > 0 && $1 == "source = ") print version, $2; else print version, "path"
    }' "$1"
}

# Move every published or Git copy of heliosdb-proxy in a clone's Cargo.lock to this checkout:
# resolve_to_candidate <clone> <log> <patch arguments>.
resolve_to_candidate() {
  local dir="$1" log="$2" version source
  shift 2
  while read -r version source; do
    [ "$source" != path ] || continue
    # The update of another copy may already have moved this one.
    locked_copies "$dir/Cargo.lock" | grep -xF "$version $source" >/dev/null || continue
    (cd "$dir" && { cargo update "$@" "heliosdb-proxy@$version" --precise "$VERSION" ||
      cargo update "$@" "heliosdb-proxy@$version"; }) >"$log" 2>&1 </dev/null || return 1
  done < <(locked_copies "$dir/Cargo.lock")
}

# cargo check in a clone: run_cargo_check <clone> <log> <arguments>. --locked comes first
# where it can succeed: when no other heliosdb-proxy is left in Cargo.lock.
run_cargo_check() {
  local dir="$1" log="$2" copies
  shift 2
  copies="$(locked_copies "$dir/Cargo.lock")"
  if [ -f "$dir/Cargo.lock" ] && { [ -z "$copies" ] || [ "$copies" = "$VERSION path" ]; }; then
    (cd "$dir" && run_bounded cargo check --locked "$@") >"$log" 2>&1 && return 0
    grep -q -- '--locked' "$log" || return 1
  fi
  (cd "$dir" && run_bounded cargo check "$@") >"$log" 2>&1
}

# Print which heliosdb-proxy a crate graph (cargo metadata JSON) holds: "none", "candidate"
# when it is only this checkout, else every other copy and what needs it.
graph_copies() {
  "$PYTHON" - "$1" "$VERSION" "$HERE" <<'PY'
import json, os, sys

path, version, here = sys.argv[1:]
with open(path, encoding="utf-8") as fh:
    graph = json.load(fh)
names = {package["id"]: package["name"] for package in graph["packages"]}
copies = [package for package in graph["packages"] if package["name"] == "heliosdb-proxy"]
others = []
for copy in copies:
    home = os.path.realpath(os.path.dirname(copy["manifest_path"]))
    if copy["version"] != version or home != os.path.realpath(here):
        users = sorted(names[node["id"]] for node in graph["resolve"]["nodes"]
                       if copy["id"] in node["dependencies"])
        others.append(f'{copy["version"]} from {copy.get("source") or home}'
                      f' (needed by {", ".join(users)})')
print("; ".join(others) or ("candidate" if copies else "none"))
PY
}

# Report why a consumer failed, with the end of the log of the step that did.
fail_with_log() {
  echo "DOWNSTREAM: FAIL — $1. Last 25 lines:"
  tail -25 "$2" | sed 's/^/    /'
}

checked=()
planned=()
skipped=()
status=0

# Check one consumer: check_consumer <label> <local checkout or ""> <URL> <feature or "">.
# Without a feature its whole workspace is checked.
check_consumer() {
  local label="$1" local_dir="$2" url="$3" feature="$4"
  local work_dir="$local_dir" source_desc="local ($local_dir)"
  local log="$LOG_DIR/downstream-${label//\//-}.log"
  [ -n "$local_dir" ] || source_desc="remote ($url)"

  if [ "$MODE" != "dry" ]; then
    work_dir="$LOG_DIR/consumers/$label"
    mkdir -p "$(dirname "$work_dir")"
    if [ -n "$local_dir" ]; then
      if ! git clone --quiet --shared "$local_dir" "$work_dir" >"$log" 2>&1; then
        fail_with_log "could not stage local repo $local_dir" "$log"
        return 1
      fi
      GIT_OPTIONAL_LOCKS=0 git -C "$local_dir" diff --quiet HEAD ||
        echo "DOWNSTREAM: $label — uncommitted changes in $local_dir are not part of this check"
    elif ! git clone --quiet --depth 1 "$url" "$work_dir" >"$log" 2>&1; then
      fail_with_log "could not clone $url" "$log"
      return 1
    fi
    if [ ! -f "$work_dir/Cargo.toml" ]; then
      echo "DOWNSTREAM: FAIL — $label has no Cargo.toml at $work_dir"
      return 1
    fi
  elif [ -z "$local_dir" ]; then
    echo "DOWNSTREAM: $label [$source_desc] — dry run, would shallow-clone and check against $HERE"
    planned+=("$label")
    return 0
  fi

  local deps copies
  if ! deps="$(inspect_deps "$work_dir")"; then
    echo "DOWNSTREAM: FAIL — $label: cannot read the manifests in $work_dir"
    return 1
  fi
  copies="$(locked_copies "$work_dir/Cargo.lock")"
  if [ -z "$deps$copies" ] && [ -n "$feature" ]; then
    echo "DOWNSTREAM: $label — no heliosdb-proxy dependency (nothing to check)"
    skipped+=("$label")
    return 0
  fi

  # Compare the pins. A declaration outside the root manifest is only compiled with --workspace.
  local manifest pin kind value compat git_url root_only=0
  local -a git_urls=()
  [ -z "$deps" ] || root_only=1
  while IFS=$'\x1f' read -r manifest pin kind value; do
    [ -n "$manifest" ] || continue
    [ "$manifest" = Cargo.toml ] || root_only=0
    compat="$(check_pin_compat "$pin" "$VERSION")"
    echo "DOWNSTREAM: $label [$source_desc] pins '${pin:-<none>}' [$compat] via $kind${value:+ $value} in $manifest"
    case "$compat" in
      exact-mismatch|incompat)
        if [ "$MODE" = "apply" ] && [ -n "$local_dir" ] && [ "$compat" = "exact-mismatch" ]; then
          if ! apply_pin "$local_dir" "$manifest" || ! apply_pin "$work_dir" "$manifest"; then
            echo "DOWNSTREAM: FAIL — $label: could not rewrite the pin in $manifest; edit it by hand"
            return 1
          fi
          echo "DOWNSTREAM: $label pin rewritten to =$VERSION (commit this in $local_dir)"
        else
          echo "DOWNSTREAM: FAIL — $label pin '$pin' is incompatible with Proxy $VERSION (--apply rewrites exact pins in a local checkout)"
          return 1
        fi
        ;;
      unknown)
        echo "DOWNSTREAM: WARN — could not classify version requirement '$pin' for $label; proceeding to cargo check"
        ;;
    esac
    if [ "$kind" = git ]; then
      git_urls+=("$value")
    elif [ "$kind" = path ] && [ "$MODE" != dry ]; then
      echo "DOWNSTREAM: $label — its path $value is replaced by this checkout in the clone"
      rewrite_dep "$work_dir/$manifest" path "$HERE"
    fi
  done <<<"$deps"

  local plan="against $HERE"
  local -a feature_args=() check_args=(--workspace) patch=()
  if [ -n "$feature" ]; then
    feature_args=(--features "$feature")
    [ "$root_only" -eq 0 ] || check_args=()
    check_args+=("${feature_args[@]}")
  fi
  [ -n "$deps$copies" ] || plan="(no heliosdb-proxy dependency)"

  if [ "$MODE" = "dry" ]; then
    echo "DOWNSTREAM: $label [$source_desc] — dry run, would run cargo check ${check_args[*]} $plan"
    checked+=("$label")
    return 0
  fi

  if [ -n "$deps$copies" ]; then
    # Another dependency may take it from a Git repository of its own.
    while read -r _ value; do
      case "$value" in git+*) value="${value#git+}"; value="${value%%#*}"; git_urls+=("${value%%\?*}") ;; esac
    done <<<"$copies"
    patch=(--config "patch.crates-io.heliosdb-proxy.path=\"$HERE\"")
    while read -r git_url; do
      [ -z "$git_url" ] || patch+=(--config "patch.\"$git_url\".heliosdb-proxy.path=\"$HERE\"")
    done < <(printf '%s\n' "${git_urls[@]}" | sort -u)
    if ! resolve_to_candidate "$work_dir" "$log" "${patch[@]}"; then
      fail_with_log "$label: cargo update could not move its Cargo.lock to Proxy $VERSION" "$log"
      return 1
    fi
  fi

  echo "DOWNSTREAM: $label [$source_desc] — cargo check ${check_args[*]} $plan (log: $log)"
  if ! run_cargo_check "$work_dir" "$log" "${patch[@]}" "${check_args[@]}"; then
    fail_with_log "$label does not compile against Proxy $VERSION" "$log"
    return 1
  fi

  # The proof: --locked makes cargo report the graph that was just compiled.
  local metadata="${log%.log}.json" graph
  log="${log%.log}-metadata.log"
  if ! (cd "$work_dir" && cargo metadata --locked --format-version 1 "${patch[@]}" "${feature_args[@]}") \
    >"$metadata" 2>"$log" || ! graph="$(graph_copies "$metadata" 2>>"$log")"; then
    fail_with_log "$label: cannot tell which heliosdb-proxy was compiled" "$log"
    return 1
  fi
  if [ "$graph" = none ] && [ -z "$deps$copies" ]; then
    echo "DOWNSTREAM: $label — PASS (no heliosdb-proxy in its crate graph)"
  elif [ "$graph" = none ]; then
    echo "DOWNSTREAM: FAIL — $label compiled without heliosdb-proxy, so $VERSION was not checked"
    return 1
  elif [ "$graph" != candidate ]; then
    echo "DOWNSTREAM: FAIL — $label compiled with another heliosdb-proxy than $VERSION at $HERE: $graph"
    return 1
  else
    echo "DOWNSTREAM: $label — PASS (compiled with $VERSION from $HERE)"
  fi
  checked+=("$label")
}

# 1. Local sibling consumers (e.g. HeliosDB-Lite)
for spec in $CONSUMERS; do
  name="${spec%%:*}"
  if dir="$(resolve_local_dir "$name")"; then
    check_consumer "$name" "$dir" "" "${spec#*:}" || status=1
  elif [ "$REQUIRE_LITE" -eq 1 ]; then
    echo "DOWNSTREAM: FAIL — consumer $name has no Cargo.toml under $HDB (REQUIRE_LITE=1)"
    status=1
  else
    echo "DOWNSTREAM: $name — SKIP (not present locally under $HDB)"
    skipped+=("$name")
  fi
done

# 2. Published OADS repositories (open-agent-data-standards, spectx, trusttags, agent-data-tools)
if [ "$CHECK_OADS" -eq 1 ]; then
  for repo in $OADS_REPOS; do
    dir="$(resolve_local_dir "$repo")" || dir=""
    if [ -z "$dir" ] && [ "$OADS_FETCH" -ne 1 ]; then
      echo "DOWNSTREAM: oads/$repo — SKIP (not present locally and OADS_FETCH=0)"
      skipped+=("oads/$repo")
      continue
    fi
    check_consumer "oads/$repo" "$dir" "https://github.com/${OADS_ORG}/${repo}.git" "" || status=1
  done
fi

checked_str="${checked[*]:-none}"
planned_str="${planned[*]:-none}"
skipped_str="${skipped[*]:-none}"
if [ "$status" -eq 0 ] && [ "$((${#checked[@]} + ${#planned[@]}))" -eq 0 ]; then
  echo "DOWNSTREAM: FAIL — no consumer was checked (skipped: ${skipped_str})"
  status=1
fi
if [ "$status" -eq 0 ]; then
  if [ "$MODE" = "dry" ]; then
    echo "DOWNSTREAM: dry run — no pin conflicts with $VERSION (checked: ${checked_str}; planned: ${planned_str}; skipped: ${skipped_str}; nothing compiled)"
  else
    echo "DOWNSTREAM: PASS — compatible with $VERSION (checked: ${checked_str}; skipped: ${skipped_str})"
  fi
fi
exit "$status"
