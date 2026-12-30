#!/usr/bin/env bash
# scripts/reclaim-orphaned-worktrees-predicate.sh -- the orphaned-worktree
# reclaim predicate.
#
# The before_done.kind='predicate' check of the `orphaned-worktree-reclaim`
# recurrence chain (OPERATIONS.md §"Orphaned-worktree reclaim (04:00)"). A thin
# launcher: it runs one real sweep through scripts/reclaim-orphaned-worktrees.sh,
# which reads the fleet's roots, with --predicate, so the reclaim script prints
# its run summary as the last stdout line and gates on it. It reclaims as it
# checks; a re-run is safe because the sweep is idempotent and never deletes a
# branch.
#
# EXIT-CODE CONTRACT (the DeterministicRunner reads the exit code only):
#   0  every root swept clean -> the link is done. Skipped parkings are
#      counted in the summary line but do not fail it.
#   1  some root counted a failed removal, was refused as not a repository
#      root, or raised. The last stdout line is the JSON summary naming it.
#      Exception: with no roots listed and no resolvable main checkout, the
#      script exits 1 with a traceback before any sweep, and prints no summary.
#   2  usage error.
#   any other non-zero (127 and the like): the launcher, the wrapper or its
#      roots lib could not start. There is no summary line.
# Any non-zero exit surfaces as a born-at-L2 milestone_check_failed on the link.
#
# Arguments are forwarded after --predicate (--repo, --check, --min-age-hours).
# Stdlib-only, like the wrapper: python3, no uv, no .env.
#
# This path is a contract with the orphaned-worktree-reclaim chain's seed link:
# do not rename it.
set -euo pipefail

case "${BASH_SOURCE[0]}" in */*) _self_dir="${BASH_SOURCE[0]%/*}" ;; *) _self_dir=. ;; esac

exec "$_self_dir/reclaim-orphaned-worktrees.sh" --predicate "$@"
