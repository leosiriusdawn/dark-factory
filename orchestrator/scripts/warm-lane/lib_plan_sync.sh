#!/usr/bin/env bash
# orchestrator/scripts/warm-lane/lib_plan_sync.sh — does a lane's ref still hold
# the work its .task/plan.json says it committed? Designed to be sourced, not
# executed.
#
#   plan_sync_read <lane-dir>   publishes the six globals below
#
# The ANCHOR is the last done plan entry that carries a commit. Steps commit
# atop each other, so an anchor still on the branch means every earlier one is.
#
# Both functions return 0 whatever they find and only ever read: no plan, no
# .task/ dir and no ref is created, moved or repaired. Rationale, the port's
# reify source and the known false positive: README.md "Delta 22".

if [ "${_DF_LIB_PLAN_SYNC_SH_SOURCED:-}" = "1" ]; then
    return 0 2>/dev/null || true
fi
_DF_LIB_PLAN_SYNC_SH_SOURCED=1

# Resolved while sourcing, when BASH_SOURCE is reliable, and without forking
# dirname (README.md "Delta 7").
_plan_sync_src="${BASH_SOURCE[0]}"
_plan_sync_dir='.'
case "$_plan_sync_src" in
    */*) _plan_sync_dir="${_plan_sync_src%/*}"
         [ -n "$_plan_sync_dir" ] || _plan_sync_dir='/' ;;
esac
_PLAN_RECORD_READER="$(cd "$_plan_sync_dir" && pwd)/read_plan_record.py"
unset _plan_sync_src _plan_sync_dir

PLAN_SYNC_STATE='-'     # OK | REWRITTEN | STRANDED | UNKNOWN | -
PLAN_SYNC_CAUSE=''      # why STATE is UNKNOWN; empty otherwise
PLAN_SYNC_DETAIL=''     # the reader's own message for that cause, if it gave one
PLAN_ANCHOR_ID=''       # the anchor entry's id; empty when there is no anchor
PLAN_ANCHOR_COMMIT=''   # the anchor entry's commit; empty likewise
PLAN_TASK_ID=''         # the plan's own task_id; empty when absent

# _plan_sync_record <lane-dir> — prints the lane's plan path when a readable
# file is there, following the .task/plan.json symlink; nothing otherwise.
_plan_sync_record() {
    local record="$1/.task/plan.json"
    [ -f "$record" ] && [ -r "$record" ] || return 0
    printf '%s' "$record"
}

# _plan_sync_load <record>
# Sets PLAN_TASK_ID, PLAN_ANCHOR_ID and PLAN_ANCHOR_COMMIT from one read of
# <record>, or PLAN_SYNC_CAUSE and PLAN_SYNC_DETAIL when the reader refused it.
#
# One capture carries both streams without a temp file, as
# <stderr>\001<rc>\001<stdout>. The reader never prints a control character on
# stdout, so the last two \001 are always these two.
_plan_sync_load() {
    local framed out rc line
    local -a fields
    framed="$(
        exec 2>&1
        rc=0
        out="$(python3 -I -S "$_PLAN_RECORD_READER" "$1")" || rc=$?
        printf '\001%s\001%s' "$rc" "$out"
    )" || true
    out="${framed##*$'\001'}"
    framed="${framed%$'\001'*}"
    rc="${framed##*$'\001'}"
    case "$rc" in
        0)  mapfile -t fields <<< "$out"
            PLAN_TASK_ID="${fields[0]:-}"
            PLAN_ANCHOR_ID="${fields[1]:-}"
            PLAN_ANCHOR_COMMIT="${fields[2]:-}"
            return 0 ;;
        3)  PLAN_SYNC_CAUSE='unparseable-record' ;;
        4)  PLAN_SYNC_CAUSE='no-readable-record' ;;
        *)  PLAN_SYNC_CAUSE='reader-unavailable' ;;
    esac
    while IFS= read -r line; do
        [ -z "$line" ] || PLAN_SYNC_DETAIL="$line"
    done <<< "${framed%$'\001'*}"
}

# plan_sync_read <lane-dir>
# Call it as a plain statement: in $(...) its globals would be lost. They all
# describe one read of the plan, which its writers rewrite mid-run.
plan_sync_read() {
    PLAN_SYNC_STATE='-'
    PLAN_SYNC_CAUSE=''
    PLAN_SYNC_DETAIL=''
    PLAN_ANCHOR_ID=''
    PLAN_ANCHOR_COMMIT=''
    PLAN_TASK_ID=''

    local record
    record="$(_plan_sync_record "$1")"
    [ -n "$record" ] || return 0

    _plan_sync_load "$record"
    if [ -n "$PLAN_SYNC_CAUSE" ]; then
        PLAN_SYNC_STATE='UNKNOWN'
    fi
    return 0
}
