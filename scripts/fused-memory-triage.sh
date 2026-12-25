#!/usr/bin/env bash
# fused-memory-triage.sh -- the write-triage rollout's two scheduled entry points,
# run under the fused-memory service environment by the orchestrator watchdog's
# triage tier (scripts/_triage_watchdog.py). Described in OPERATIONS.md
# §"Write-triage rollout controller (PRD write-triage-shadow η)".
#
#   audit        -> fused-memory/scripts/triage_audit.py run   (ExecStart of the
#                   transient fm-triage-audit.service the tier registers)
#   watch [ARGS] -> fused-memory/scripts/triage_rollout.py watch ARGS
#
# Any other verb exits 64 and runs nothing: operator commands are run directly.
# Seams: REPO (the checkout), UV_BIN (scripts/lib/resolve_uv.sh). --no-sync, not
# --frozen, so a timer run never re-syncs the shared root .venv
# (tests/scripts/test_uv_run_venv_isolation.py). Exits with the command's status.
set -euo pipefail

case "${BASH_SOURCE[0]}" in */*) _self_dir="${BASH_SOURCE[0]%/*}" ;; *) _self_dir=. ;; esac
_uv_lib="$_self_dir/lib/resolve_uv.sh"
# shellcheck source=lib/resolve_uv.sh
source "$_uv_lib" || { echo "${0##*/}: ERROR: cannot load the shared uv resolver $_uv_lib -- refusing to guess which uv to run." >&2; exit 127; }

verb="${1:-}"
case "$verb" in
  audit) script="triage_audit.py"; shift; set -- run ;;
  watch) script="triage_rollout.py"; shift; set -- watch "$@" ;;
  *) echo "${0##*/}: usage: ${0##*/} audit | watch [--renderer UNIT=VERSION|absent|unrefreshed|malformed ...]" >&2; exit 64 ;;
esac

REPO="${REPO:-/home/leo/src/dark-factory}"
FM="$REPO/fused-memory"

set -a
[ -f "$REPO/.env" ] && source "$REPO/.env"
set +a
export CONFIG_PATH="${CONFIG_PATH:-$FM/config/config.yaml}"
export PROJECT_ROOT="${PROJECT_ROOT:-$REPO}"

UV_RESOLVED="$(require_uv_bin)" || exit $?
exec "$UV_RESOLVED" run --no-sync --project "$FM" python "$FM/scripts/$script" "$@"
