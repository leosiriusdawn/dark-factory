#!/usr/bin/env bash
# scripts/lib_warm_lane_worktrees.sh — Owns the warm-lane WORKTREES-dir input
# contract, in one place, for the two dark-factory scripts that take that dir
# as input: warm-lane-gc.sh and warm-lane-gc-sweep.sh.
#
# The contract (reify PRD docs/prds/v0_6/warm-lane-scripts-one-lock-one-env-one-oracle.md
# L2, D4/D5; reify task 8635):
#   - REIFY_WARM_LANE_WORKTREES names the worktrees dir (the dir holding the
#     lanes and their `<lane>.lock` siblings).
#   - REIFY_WARM_LANE_MOUNT keeps its one meaning: the XFS mount, which holds
#     base/ and worktrees/. With only the mount set, the worktrees dir is
#     <mount>/worktrees.
#   - An explicit flag beats both; the caller applies that, since only it parses
#     its own argv.
#   - Four alias names are retired, and setting any of them is a wiring error.
#
# Each consumer reads the env names ITSELF and passes the values in, so this
# lib reads no globals but its own retired-name list.
#
# Vendored from reify (branch task/8635); reify's third function,
# warm_lane_worktrees_warn_if_mount, is left out here — see
# orchestrator/scripts/warm-lane/README.md "Delta 21".
#
# FUNCTIONS (defined when sourced):
#   warm_lane_worktrees_resolve <worktrees_value> <xfs_mount>
#       Prints <worktrees_value> unchanged when it is non-empty; otherwise
#       `${xfs_mount%/}/worktrees` when <xfs_mount> is non-empty; otherwise
#       nothing. Always returns 0. Runs no commands.
#
#   warm_lane_worktrees_refuse_retired
#       For each name in WARM_LANE_WORKTREES_RETIRED that is set non-empty,
#       writes one stderr line naming it and REIFY_WARM_LANE_WORKTREES. Returns
#       2 if any fired, else 0. Callers: `warm_lane_worktrees_refuse_retired ||
#       exit 2`, right after argument parsing and before acting.
#
# Sourced, never executed: no `set -e`, no `exit`.

# The ONE list of retired worktrees-dir alias names. Each was a script-private
# spelling of the worktrees dir; REIFY_WARM_LANE_WORKTREES replaces all four.
WARM_LANE_WORKTREES_RETIRED=(
    REIFY_WARM_LANE_GC_MOUNT
    REIFY_WARM_LANE_GC_WORKTREES_DIR
    REIFY_WARM_LANE_GC_SWEEP_MOUNT
    REIFY_LANE_LEAK_WORKTREES
)

warm_lane_worktrees_resolve() {
    local worktrees="${1:-}" mount="${2:-}"
    if [ -n "$worktrees" ]; then
        printf '%s\n' "$worktrees"
    elif [ -n "$mount" ]; then
        printf '%s\n' "${mount%/}/worktrees"
    fi
    return 0
}

warm_lane_worktrees_refuse_retired() {
    local name fired=0
    for name in "${WARM_LANE_WORKTREES_RETIRED[@]}"; do
        if [ -n "${!name:-}" ]; then
            printf 'ERROR: %s is retired; set REIFY_WARM_LANE_WORKTREES (the warm-lane worktrees dir; default $REIFY_WARM_LANE_MOUNT/worktrees) and unset %s\n' \
                "$name" "$name" >&2
            fired=1
        fi
    done
    [ "$fired" -eq 0 ] || return 2
    return 0
}
