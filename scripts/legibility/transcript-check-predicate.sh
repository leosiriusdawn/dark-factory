#!/usr/bin/env bash
# scripts/legibility/transcript-check-predicate.sh -- the legibility transcript
# check predicate.
#
# The before_done.kind='predicate' check of the
# legibility-transcript-check-<project> recurrence chains (OPERATIONS.md
# §"Nightly legibility transcript check (04:00)"). It runs the
# registry<->transcript detector, check_transcript_persistence.py, with
# --predicate for the one project id it is given. Deliberately WITHOUT
# --check-preventer, as task 5859 decided for the retired timer.
#
# EXIT-CODE CONTRACT (the DeterministicRunner reads the exit code only):
#   0  no lost transcript, or every lost-transcript finding was posted to its
#      own escalate_info alarm -> the link is done.
#   1  a finding the detector could not post, or a crash. The last stdout line
#      is the JSON verdict counts when the detector got that far.
#   2  usage error: anything but exactly one <project_id>.
#   any other non-zero (127 and the like): the launcher could not load
#      resolve_uv.sh or resolve uv, or uv could not start the detector. There
#      is no JSON line.
# Any non-zero exit surfaces as a born-at-L2 milestone_check_failed on the link.
#
# uv is resolved through scripts/lib/resolve_uv.sh (UV_BIN pins it). --no-sync,
# not --frozen, so a link never re-syncs the shared root .venv
# (tests/scripts/test_uv_run_venv_isolation.py). PYTHONPATH carries scripts/,
# as the retired unit's Environment= did.
#
# This path is a contract with the legibility-transcript-check-<project> seed
# links: do not rename it.
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: ${0##*/} <project_id>" >&2
  exit 2
fi

case "${BASH_SOURCE[0]}" in */*) _self_dir="${BASH_SOURCE[0]%/*}" ;; *) _self_dir=. ;; esac
_uv_lib="$_self_dir/../lib/resolve_uv.sh"
# shellcheck source=../lib/resolve_uv.sh
source "$_uv_lib" || { echo "${0##*/}: ERROR: cannot load the shared uv resolver $_uv_lib -- refusing to guess which uv to run." >&2; exit 127; }

UV_RESOLVED="$(require_uv_bin)" || exit $?
REPO_ROOT="$(cd "$_self_dir/../.." && pwd -P)"
export PYTHONPATH="$REPO_ROOT/scripts${PYTHONPATH:+:$PYTHONPATH}"

exec "$UV_RESOLVED" run --no-sync --project "$REPO_ROOT/shared" python "$REPO_ROOT/scripts/legibility/check_transcript_persistence.py" --predicate --project-id "$1"
