#!/usr/bin/env bash
# Proves that the fault matrix (tests/fault_matrix) can fail.
#
# Each patch in fault-matrix-mutants/ plants one defect. cases.tsv there names
# the case that must catch it, and the violation the case must report. The
# source tree is never changed: the patches are applied to a copy of it.
#
# Usage: fault-matrix-mutants.sh [--check] [patch name...]
#
#   --check   only test that every patch still applies to this tree, without a
#             copy and without a build. Run it after a change to a patched file.
#   names     only these patches, for example 02-commit-replayed
#
# Settings (environment):
#   FAULT_MATRIX_WORK    work directory, outside of the source tree. It keeps
#                        the copy, the build and the logs, a few GB.
#                        Default: $HOME/.cache/fault-matrix-mutants
#   FAULT_MATRIX_CARGO   the cargo command, for a wrapper in front of it or a
#                        toolchain, for example "cargo +stable". Default: cargo
#   FAULT_MATRIX_REPEAT  how often each case runs, with and without the defect.
#                        Default: 5
#
# One build of the test and one of the program per patch, one after the other.
# Exit status: 0 if every selected defect was caught, 1 if one was not, 2 if
# the proof could not be made (a patch does not apply, a build fails, or a
# case fails without a defect).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/temp.sh
. "$HERE/../lib/temp.sh"
trap hdb_cleanup_tmp EXIT
ROOT="$(cd "$HERE/../.." && pwd)"
PATCHES="$HERE/fault-matrix-mutants"
WORK="${FAULT_MATRIX_WORK:-$HOME/.cache/fault-matrix-mutants}"
REPEAT="${FAULT_MATRIX_REPEAT:-5}"
read -r -a CARGO <<< "${FAULT_MATRIX_CARGO:-cargo}"

die() { printf 'fault-matrix-mutants: %s\n' "$*" >&2; exit 2; }

CHECK=0
SELECTED=()
for arg in "$@"; do
  case "$arg" in
    --check) CHECK=1 ;;
    -*) die "unknown option $arg" ;;
    *) SELECTED+=("$arg") ;;
  esac
done
[[ "$REPEAT" =~ ^[1-9][0-9]*$ ]] || die "FAULT_MATRIX_REPEAT must be a positive number"
command -v git >/dev/null || die "git is missing"
command -v python3 >/dev/null || die "python3 is missing"

# ---- the table --------------------------------------------------------------

NAMES=(); CASES=(); EXPECTED=()
while IFS=$'\t' read -r name case violation; do
  case "$name" in ''|'#'*) continue ;; esac
  if [ "${#SELECTED[@]}" -gt 0 ]; then
    wanted=0
    for one in "${SELECTED[@]}"; do [ "$one" != "$name" ] || wanted=1; done
    [ "$wanted" = 1 ] || continue
  fi
  [ -f "$PATCHES/$name.patch" ] || die "$name.patch is missing"
  NAMES+=("$name"); CASES+=("$case"); EXPECTED+=("$violation")
done < "$PATCHES/cases.tsv"
[ "${#NAMES[@]}" -gt 0 ] || die "no patch is selected"
if [ "${#SELECTED[@]}" -gt 0 ] && [ "${#SELECTED[@]}" -ne "${#NAMES[@]}" ]; then
  die "a name is not in cases.tsv: ${SELECTED[*]}"
fi
# A patch without a case would not be missed by anybody.
if [ "${#SELECTED[@]}" -eq 0 ]; then
  for file in "$PATCHES"/*.patch; do
    listed=0
    for name in "${NAMES[@]}"; do [ "$file" != "$PATCHES/$name.patch" ] || listed=1; done
    [ "$listed" = 1 ] || die "$file is not in cases.tsv"
  done
fi

# Applies a patch to the tree $1 with the further options given. git accepts a
# moved hunk, but no differing context. The copy is no repository, and git must
# not take one around it for its own: it would then skip the files silently.
apply() {
  local tree="$1" name="$2"
  shift 2
  GIT_CEILING_DIRECTORIES="$(dirname "$tree")" \
    git -C "$tree" apply -p1 "$@" "$PATCHES/$name.patch"
}

for name in "${NAMES[@]}"; do
  apply "$ROOT" "$name" --check || die "$name does not apply to this tree"
done
if [ "$CHECK" = 1 ]; then
  printf 'all %d patches apply\n' "${#NAMES[@]}"
  exit 0
fi

# ---- the copy ---------------------------------------------------------------

mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd -P)"
case "$WORK/" in
  "$(cd "$ROOT" && pwd -P)"/*) die "the work directory $WORK is inside the source tree" ;;
esac
TREE="$WORK/tree"
MARK="$WORK/.fault-matrix-mutants"
if [ -e "$TREE" ] && [ ! -e "$MARK" ]; then
  die "$TREE exists and is not from this script"
fi
touch "$MARK"
rm -rf -- "$TREE"
mkdir -p "$TREE" "$WORK/bin" "$WORK/logs"
# Tracked and new files, without the ignored ones and those that are deleted.
# They get the time of now (-m): an earlier, interrupted run may have left
# objects of a patched file that are newer than the file in the source tree.
git -C "$ROOT" ls-files -co --exclude-standard -z |
  while IFS= read -r -d '' file; do
    if [ -e "$ROOT/$file" ] || [ -L "$ROOT/$file" ]; then printf '%s\0' "$file"; fi
  done |
  tar -C "$ROOT" --null --no-recursion -T - -cf - |
  tar -C "$TREE" -xmf -
patched_files() { sed -n 's|^+++ b/||p' "$PATCHES/$1.patch"; }

# ---- builds and runs --------------------------------------------------------

export CARGO_TARGET_DIR="$WORK/target"

# Builds with the cargo arguments from $2 on and prints the path of the
# executable of the target named $1.
build() {
  local target="$1"
  shift
  (cd "$TREE" && "${CARGO[@]}" "$@" --message-format=json) > "$WORK/logs/build.json" ||
    die "the build failed: cargo $*"
  python3 - "$target" "$WORK/logs/build.json" <<'PY'
import json
import sys

found = None
with open(sys.argv[2], encoding="utf-8") as messages:
    for line in messages:
        if not line.startswith("{"):
            continue  # a line of a wrapper
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact":
            continue
        if message["target"]["name"] == sys.argv[1] and message.get("executable"):
            found = message["executable"]
if found is None:
    sys.exit(f"cargo built no executable named {sys.argv[1]}")
print(found)
PY
}

# Runs case $2 with the program $1 and writes the output to $3.
run_case() {
  (
    cd "$TREE"
    export FAULT_MATRIX_PROXY="$1" FAULT_MATRIX_CASE="$2" FAULT_MATRIX_REPEAT="$REPEAT"
    "$TEST" --exact single_faults --nocapture
  ) > "$3" 2>&1
}

printf 'building the test and the program without a defect\n'
built="$(build fault_matrix test --locked --test fault_matrix --no-run)" || exit 2
TEST="$WORK/bin/fault_matrix"
cp -f -- "$built" "$TEST"
built="$(build heliosdb-proxy build --locked --bin heliosdb-proxy)" || exit 2
SOUND="$WORK/bin/proxy-sound"
cp -f -- "$built" "$SOUND"
SOUND_SUM="$(sha256sum < "$SOUND")"

for at in "${!NAMES[@]}"; do
  log="$WORK/logs/${NAMES[$at]}.sound.log"
  if ! run_case "$SOUND" "${CASES[$at]}" "$log"; then
    die "${CASES[$at]} fails without a defect, see $log"
  fi
  # A filter that matches nothing passes too.
  # With one test thread the test's name stands before it on the same line.
  grep -q "single_faults: $REPEAT runs " "$log" || die "${CASES[$at]} did not run, see $log"
done
printf 'without a defect all %d cases pass %d times\n' "${#NAMES[@]}" "$REPEAT"

missed=0
for at in "${!NAMES[@]}"; do
  name="${NAMES[$at]}"; case="${CASES[$at]}"; violation="${EXPECTED[$at]}"
  apply "$TREE" "$name" || die "$name does not apply to the copy"
  built="$(build heliosdb-proxy build --locked --bin heliosdb-proxy)" || exit 2
  mutant="$WORK/bin/proxy-$name"
  cp -f -- "$built" "$mutant"
  [ "$(sha256sum < "$mutant")" != "$SOUND_SUM" ] || die "$name does not change the program"
  log="$WORK/logs/$name.log"
  result=missed
  if ! run_case "$mutant" "$case" "$log" &&
    grep -q "^FAULT-MATRIX violation=$violation " "$log"; then
    result=caught
  else
    missed=$((missed + 1))
  fi
  printf '%-6s  %-40s  %-40s  %s\n' "$result" "$name" "$case" "$violation"
  rm -f -- "$mutant"
  apply "$TREE" "$name" --reverse || die "$name cannot be taken back"
  # The file is as before, but must count as newer than the build.
  patched_files "$name" | while IFS= read -r file; do touch "$TREE/$file"; done
done

printf '%d of %d defects caught, logs in %s\n' \
  "$((${#NAMES[@]} - missed))" "${#NAMES[@]}" "$WORK/logs"
[ "$missed" -eq 0 ]
