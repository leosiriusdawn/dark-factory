#!/usr/bin/env bash
# orchestrator/scripts/warm-lane/lib_lane_lock.sh — the per-lane mutex
# `<worktrees-dir>/<lane>.lock`: its path, the exclusive acquire and the release,
# for warm-lane-gc.sh. Designed to be sourced, not executed.
#
# The file must be the one verify_cancel.py::lane_lock_path names, or the mutex
# is two mutexes (pinned by orchestrator/tests/test_lane_lock_lib.py).
#
# LANE_LOCK_FD=8
#     The one descriptor the lock is held on. Bash cannot open a numbered FD from
#     a variable without `eval`, so the statements below spell 8 literally.
#
# lane_lock_path <lane_dir>
#     Prints `<lane_dir>.lock`, the lane's SIBLING, never a path inside it.
#
# lane_lock_acquire <lane_dir> <wait>
#     Creates and exclusively locks that file. <wait> is 0 (non-blocking), a
#     number of seconds, or `unlimited`. Never aborts a `set -e` caller. Returns
#       0   held on FD 8 until lane_lock_release or the shell exits;
#       75  contended: one `LANE_LOCK_CONTENDED:` line on stderr;
#       64  <wait> is malformed, and nothing was opened or created;
#       1   anything else: this shell already holds a lane lock (one per shell,
#           since re-opening FD 8 would release the first), flock is missing or
#           failed, or the file cannot be opened.
#     FD 8 is closed again on every non-zero return after the open.
#
# lane_lock_release
#     Drops the lock THIS shell acquired, for every process that holds a dup of
#     it, and closes FD 8. Otherwise a no-op. Always returns 0. It keys on the
#     $BASHPID owner record, never on FD 8 being open or locked, because a
#     subshell of the acquirer and a child handed the lock have both and own
#     neither. Why the close alone is not enough: README.md "Delta 23".
#
# Vendored from reify's scripts/lib_lane_lock.sh, whose names and function
# bodies are kept so the two copies stay diffable. Its lane_lock_probe and
# lane_lock_assert_held are left out (README.md "Delta 23").

if [ "${_REIFY_LIB_LANE_LOCK_SH_SOURCED:-}" = "1" ]; then
    return 0 2>/dev/null || true
fi
_REIFY_LIB_LANE_LOCK_SH_SOURCED=1

# The exit status asked of flock for "would block". `flock -n` and `flock -w`
# otherwise exit a bare 1 there, which is also what a broken flock exits, and a
# wiring fault would read as a live consumer.
LANE_LOCK_PROBE_CONFLICT_RC=124

LANE_LOCK_FD=8

# Who took the lock (the acquiring shell's $BASHPID) and which. Not a boolean: a
# `( )` subshell inherits every variable, and its `flock -u` would drop the
# parent's lock. Not exported, so no child can inherit it either.
_REIFY_LANE_LOCK_OWNER_PID=''
_REIFY_LANE_LOCK_HELD_PATH=''

lane_lock_path() {
    printf '%s\n' "${1%/}.lock"
}

lane_lock_acquire() {
    local lane_dir="$1" wait="$2" lock rc=0

    case "$wait" in
        unlimited) ;;
        ''|*[!0-9]*)
            echo "lane_lock_acquire: wait must be 0, a non-negative integer or 'unlimited' (got '$wait')" >&2
            return 64
            ;;
    esac

    if [ -n "$_REIFY_LANE_LOCK_OWNER_PID" ]; then
        echo "lane_lock_acquire: lane lock already held by this shell: $_REIFY_LANE_LOCK_HELD_PATH" >&2
        return 1
    fi

    if ! command -v flock >/dev/null 2>&1; then
        echo "lane_lock_acquire: flock is missing or not executable" >&2
        return 1
    fi

    lock="$(lane_lock_path "$lane_dir")"
    # Never `exec 8>"$lock" 2>/dev/null`: a redirect on a command-less exec is
    # PERMANENT and would silence the caller.
    exec 8>"$lock" || {
        echo "lane_lock_acquire: cannot open the lane lock for writing: $lock" >&2
        return 1
    }

    if [ "$wait" = unlimited ]; then
        flock -x 8 || rc=$?
    elif [ "$wait" = 0 ]; then
        flock -x -n -E "$LANE_LOCK_PROBE_CONFLICT_RC" 8 || rc=$?
    else
        flock -x -w "$wait" -E "$LANE_LOCK_PROBE_CONFLICT_RC" 8 || rc=$?
    fi

    if [ "$rc" -eq "$LANE_LOCK_PROBE_CONFLICT_RC" ]; then
        exec 8>&-
        if [ "$wait" = 0 ]; then
            echo "LANE_LOCK_CONTENDED: Lane lock held by a live consumer (flock -n failed): $lock" >&2
        else
            echo "LANE_LOCK_CONTENDED: Lane lock still held by a live consumer after waiting ${wait}s (flock -w timed out): $lock" >&2
        fi
        return 75
    fi
    if [ "$rc" -ne 0 ]; then
        exec 8>&-
        echo "lane_lock_acquire: flock exited $rc on $lock, which is neither acquired (0) nor would-block ($LANE_LOCK_PROBE_CONFLICT_RC)" >&2
        return 1
    fi

    _REIFY_LANE_LOCK_OWNER_PID="$BASHPID"
    _REIFY_LANE_LOCK_HELD_PATH="$lock"
    return 0
}

lane_lock_release() {
    if [ -z "$_REIFY_LANE_LOCK_OWNER_PID" ] ||
       [ "$_REIFY_LANE_LOCK_OWNER_PID" != "$BASHPID" ]; then
        return 0
    fi
    # Every command is `|| true`-guarded: a failing command inside a caller's
    # EXIT trap would abort the trap mid-way and lose the exit status. The
    # close is deliberately NOT `exec 8>&- 2>/dev/null || true`: an `exec`
    # carrying redirections and NO command applies them PERMANENTLY.
    flock -u 8 2>/dev/null || true
    exec 8>&- || true
    _REIFY_LANE_LOCK_OWNER_PID=''
    _REIFY_LANE_LOCK_HELD_PATH=''
    return 0
}
