#!/usr/bin/env bash
# fused-memory-overtaken-claims.sh -- run one scheduled overtaken-claim
# adjudicator sweep (fused-memory/scripts/overtaken_claims.py sweep) under the
# fused-memory service environment, after rebuilding the landed-files index of
# every project root the sweep covers. ExecStart of
# scripts/fused-memory-overtaken-claims.service; the job is described in
# OPERATIONS.md §"Nightly overtaken-claim adjudicator (02:45)".
#
# That environment includes fused-memory.service's DASHBOARD_KNOWN_PROJECT_ROOTS,
# read from the installed unit on every run by
# scripts/lib/known_project_roots.sh, so `roots`, the rebuilds and `sweep`
# cover exactly the server's projects.
#
# Seams: REPO (the checkout), OVERTAKEN_CLAIMS_CMD (replaces the
# `uv run --no-sync --project "$FM" python` prefix). --no-sync, not --frozen,
# so a timer run never re-syncs the shared root .venv
# (tests/scripts/test_uv_run_venv_isolation.py). Arguments pass through after
# `sweep`.
#
# A failing `roots` or rebuild never stops the sweep: a stale index only
# delays a file claim to a later night. Exit status: the sweep's when it
# failed, else 1 when `roots` or a rebuild failed, else 0.
set -euo pipefail

case "${BASH_SOURCE[0]}" in */*) _self_dir="${BASH_SOURCE[0]%/*}" ;; *) _self_dir=. ;; esac
_uv_lib="$_self_dir/lib/resolve_uv.sh"
# shellcheck source=lib/resolve_uv.sh
source "$_uv_lib" || { echo "${0##*/}: ERROR: cannot load the shared uv resolver $_uv_lib -- refusing to guess which uv to run." >&2; exit 127; }
_roots_lib="$_self_dir/lib/known_project_roots.sh"
# shellcheck source=lib/known_project_roots.sh
source "$_roots_lib" || { echo "${0##*/}: ERROR: cannot load the shared project-roots reader $_roots_lib -- refusing to sweep without the fleet's roots." >&2; exit 127; }

REPO="${REPO:-/home/leo/src/dark-factory}"
FM="$REPO/fused-memory"

set -a
[ -f "$REPO/.env" ] && source "$REPO/.env"
set +a
export CONFIG_PATH="${CONFIG_PATH:-$FM/config/config.yaml}"
export PROJECT_ROOT="${PROJECT_ROOT:-$REPO}"
export FALKORDB_URI="${FALKORDB_URI:-redis://localhost:6379}"

if [ -n "${OVERTAKEN_CLAIMS_CMD:-}" ]; then
  # shellcheck disable=SC2206
  RUN_CMD=(${OVERTAKEN_CLAIMS_CMD})
else
  UV_RESOLVED="$(require_uv_bin)" || exit $?
  RUN_CMD=("$UV_RESOLVED" run --no-sync --project "$FM" python)
fi

import_known_project_roots

prelude_failed=0

# Captured, not piped: a pipe would hide the status of `roots`, and the
# output of a failed `roots` is not trusted, so it rebuilds nothing.
roots_status=0
roots_out="$("${RUN_CMD[@]}" "$FM/scripts/overtaken_claims.py" roots)" || roots_status=$?
if [ "$roots_status" -ne 0 ]; then
  echo "${0##*/}: ERROR: overtaken_claims.py roots exited $roots_status; sweeping without a landed-files rebuild" >&2
  prelude_failed=1
else
  mapfile -t roots <<<"$roots_out"
  for root in "${roots[@]}"; do
    [ -n "$root" ] || continue
    rebuild_status=0
    "${RUN_CMD[@]}" "$FM/scripts/rebuild_task_landed_files.py" --project-root "$root" --apply || rebuild_status=$?
    if [ "$rebuild_status" -ne 0 ]; then
      echo "${0##*/}: ERROR: landed-files rebuild of $root exited $rebuild_status" >&2
      prelude_failed=1
    fi
  done
fi

sweep_status=0
"${RUN_CMD[@]}" "$FM/scripts/overtaken_claims.py" sweep "$@" || sweep_status=$?
if [ "$sweep_status" -ne 0 ]; then
  exit "$sweep_status"
fi
exit "$prelude_failed"
