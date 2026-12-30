#!/usr/bin/env bash
# orchestrator/tests/warm-lane/lib_warm_lane_audit_harness.sh
# The runner, fixture builders and report readers shared by the
# warm-lane-audit.sh suites, test_warm_lane_audit*.sh.
#
# Caller contract: before the first run_helper call, the caller sets SCRIPT to
# the warm-lane-audit.sh under test and ERR_FILE to a scratch file registered in
# its own _TMPDIRS. run_helper sets OUT, ERR_OUT and RC.
#
# No EXIT trap, _TMPDIRS, _BGPIDS or cleanup() lives here, for the reason
# test_helpers.sh gives: bash EXIT traps do not stack, so each suite owns its
# own lifecycle.

_AUDIT_HARNESS_LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=orchestrator/tests/warm-lane/lib_warm_lane_paths.sh
source "$_AUDIT_HARNESS_LIB_DIR/lib_warm_lane_paths.sh"

# An inherited REIFY_* knob would point the audit at a live status oracle, state
# dir or stash repo when a suite is run by hand.
_reify_env=("${!REIFY_@}")
if [ "${#_reify_env[@]}" -gt 0 ]; then
    unset "${_reify_env[@]}"
fi
unset _reify_env

# ── run_helper ─────────────────────────────────────────────────────────────────
# Invokes warm-lane-audit.sh, capturing OUT (stdout), ERR_OUT (stderr), RC.
run_helper() {
    local rc=0
    > "$ERR_FILE"
    OUT="$(bash "$SCRIPT" "$@" 2>"$ERR_FILE")" || rc=$?
    ERR_OUT="$(cat "$ERR_FILE")"
    RC=$rc
}

# make_lane DIR [BRANCH]
# Creates a minimal standalone git repo at DIR (one initial commit on main).
# BRANCH: task/NNNN -> checkout a new branch; DETACH -> detach HEAD;
# main/"" -> stay on main. Mirrors tests/infra/test_warm_lane_preflight.sh's
# identically-named helper (Block D) — each lane is its OWN independent repo
# (not a linked worktree of a shared primary), which is sufficient for
# warm-lane-audit.sh's per-lane git predicates (merge-base/status/symbolic-ref
# all operate within a single lane's own repo).
make_lane() {
    local dir="$1" branch="${2:-}"
    git init -q -b main "$dir"
    git -C "$dir" config user.email "test@test.local"
    git -C "$dir" config user.name "Test"
    touch "$dir/README.md"
    git -C "$dir" add README.md
    git -C "$dir" commit -q -m "initial"
    case "$branch" in
        task/*)
            git -C "$dir" checkout -q -b "$branch" ;;
        DETACH)
            git -C "$dir" checkout -q --detach ;;
        main|"")
            : ;;
    esac
}

# _add_ahead_commit DIR — add a committed change NOT reachable from main.
_add_ahead_commit() {
    local dir="$1"
    echo "ahead" >> "$dir/README.md"
    git -C "$dir" add README.md
    git -C "$dir" commit -q -m "ahead-of-main commit"
}

# ── summary-line readers ──────────────────────────────────────────────────────
# _report_field <audit-stdout> <line-prefix> <key>
# Prints the integer value of <key> on the <line-prefix> summary line, or
# NOTHING when the field is absent. Deliberately does not default to 0: a
# missing field must read as missing, so an assertion can never pass against a
# field the script does not actually emit.
_report_field() {
    local out="$1" prefix="$2" key="$3"
    printf '%s\n' "$out" | grep "^${prefix} " | tr ' ' '\n' \
        | sed -n -E "s/^${key}=([0-9]+)$/\1/p" || true
    return 0
}

# _headroom_field <audit-stdout> <key> — the HEADROOM line's <key>.
_headroom_field() { _report_field "$1" HEADROOM "$2"; }

# _sum_holds <total> <part>...
# True iff every argument is a non-empty integer AND <total> equals the sum of
# the parts. An ABSENT field fails (empty is NOT 0): a summing identity must be
# proven against fields that actually exist, or it passes vacuously against a
# report that never emitted them.
_sum_holds() {
    local total="$1"; shift
    local v sum=0
    for v in "$total" "$@"; do
        case "$v" in
            ''|*[!0-9]*) return 1 ;;
        esac
    done
    for v in "$@"; do
        sum=$(( sum + v ))
    done
    [ "$total" -eq "$sum" ]
}

# _partition_holds <resident> <live> <pinned> <quarantined> <free>
_partition_holds() { _sum_holds "$@"; }

# _py_json_check <json> <python3-arg>...
# Feeds <json> to python3 on stdin; why it is shaped this way:
# orchestrator/tests/warm-lane/README.md "Delta 11".
_py_json_check() {
    printf '%s' "$1" | python3 -I "${@:2}"
}
