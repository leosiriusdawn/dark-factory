#!/usr/bin/env bash
# orchestrator/scripts/warm-lane/lib_lane_entry.sh — two questions
# warm-lane-gc.sh asks about one entry of a worktrees dir. Designed to be
# sourced, not executed.
#
#   lane_entry_matches_glob <value> <comma-separated-globs>
#       Does <value> match any of the globs?
#   lane_entry_is_git_worktree <dir>
#       Is <dir> an existing directory git resolves as a work tree or a git dir?
#
# Both answer 0 or 1, never git's own status, and print nothing. Every input is
# a parameter and every working name is `local`. The first runs no external
# command; the second runs only `git rev-parse`.
#
# Vendored verbatim from reify's scripts/lib_lane_entry.sh (README.md "Delta
# 23"). warm-lane-audit.sh still carries its own two helpers.

lane_entry_matches_glob() {
    local value="${1:-}" g
    local -a globs=()
    # Split with read: an unquoted list would also pathname-expand each glob
    # against the caller's CWD (test_warm_lane_gc.sh Block U).
    IFS=, read -r -a globs <<< "${2:-}"
    for g in "${globs[@]+"${globs[@]}"}"; do
        # shellcheck disable=SC2254
        case "$value" in
            $g) return 0 ;;
        esac
    done
    return 1
}

lane_entry_is_git_worktree() {
    local dir="${1:-}"
    [ -d "$dir" ] || return 1
    # `|| return 1`: git's own failure status (128 outside a repository) is not
    # passed through, so the predicate answers exactly 0 or 1.
    git -C "$dir" rev-parse --git-dir >/dev/null 2>&1 || return 1
}
