#!/usr/bin/env bash
# reclaim-orphaned-worktrees.sh -- run one reclaim sweep of the .worktrees-orphaned/
# parkings of every known project root. Run by the orphaned-worktree-reclaim
# chain's predicate, scripts/reclaim-orphaned-worktrees-predicate.sh, and by
# hand; the job is described in OPERATIONS.md §"Orphaned-worktree reclaim
# (04:00)".
#
# The roots are fused-memory.service's DASHBOARD_KNOWN_PROJECT_ROOTS, read from
# the installed unit on every run by scripts/lib/known_project_roots.sh. The
# reclaim script beside this wrapper is stdlib-only, so it runs under plain
# python3 with no service env.
#
# Seams: RECLAIM_ORPHANED_WT_CMD replaces the `python3` prefix. Arguments pass
# through, so `--repo R` narrows a run to one root.
set -euo pipefail

case "${BASH_SOURCE[0]}" in */*) _self_dir="${BASH_SOURCE[0]%/*}" ;; *) _self_dir=. ;; esac
_roots_lib="$_self_dir/lib/known_project_roots.sh"
# shellcheck source=lib/known_project_roots.sh
source "$_roots_lib" || { echo "${0##*/}: ERROR: cannot load the shared project-roots reader $_roots_lib -- refusing to sweep without the fleet's roots." >&2; exit 127; }

import_known_project_roots

# shellcheck disable=SC2206
CMD=(${RECLAIM_ORPHANED_WT_CMD:-python3})

exec "${CMD[@]}" "$_self_dir/reclaim_orphaned_worktrees.py" "$@"
