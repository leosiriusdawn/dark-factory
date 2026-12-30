#!/usr/bin/env bash
# orchestrator/tests/warm-lane/test_warm_lane_audit_plan_sync.sh
# What warm-lane-audit.sh does with a lane's .task/plan.json: the plan_sync and
# plan_task columns, their HEADROOM counters, and the per-lane warnings.
#
# Ported from reify tests/infra/test_warm_lane_audit.sh with its case labels
# kept, so the two copies stay comparable: Block R (R0-R33), and the parts of
# Blocks Y and AA that concern plan records (Y3, AA0-AA7). A label like R3/R3b
# is one assert deciding both of reify's. What was left out, and why these cases
# are not in test_warm_lane_audit.sh: README.md "Delta 12".
# How each verdict is reached is pinned one level down, at the merge gate, by
# orchestrator/tests/test_plan_sync_lib.py.
#
# Driven by orchestrator/tests/test_warm_lane_bash_suite.py (PORTED_TESTS).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=orchestrator/tests/warm-lane/lib_warm_lane_audit_harness.sh
source "$SCRIPT_DIR/lib_warm_lane_audit_harness.sh"
# shellcheck source=orchestrator/tests/warm-lane/test_helpers.sh
source "$SCRIPT_DIR/test_helpers.sh"
SCRIPT="$WARM_LANE_SCRIPTS_DIR/warm-lane-audit.sh"

echo "=== warm-lane-audit.sh plan_sync / plan_task tests ==="

_TMPDIRS=()
cleanup() {
    for d in "${_TMPDIRS[@]+${_TMPDIRS[@]}}"; do rm -rf "$d"; done
}
trap cleanup EXIT

ERR_FILE="$(mktemp /tmp/test-warm-lane-audit-plan-err-XXXXXX)"
_TMPDIRS+=("$ERR_FILE")
_POOLS="$(mktemp -d /tmp/test-warm-lane-audit-plan-XXXXXX)"
_TMPDIRS+=("$_POOLS")

# ──────────────────────────────────────────────────────────────────────────────
# Fixtures and report readers
# ──────────────────────────────────────────────────────────────────────────────

# make_plan DIR TASK_ID [<prereq|step>:<id>:<status>:<commit>]...
make_plan() {
    local dir="$1"
    mkdir -p "$dir/.task"
    python3 -I "$SCRIPT_DIR/../_golden_plan.py" indented "${@:2}" > "$dir/.task/plan.json"
}

# make_plan_raw DIR TEXT — TEXT verbatim, for what the golden cannot express.
make_plan_raw() {
    mkdir -p "$1/.task"
    printf '%s' "$2" > "$1/.task/plan.json"
}

# _r_commit DIR TAG — commits a file only TAG names. _add_ahead_commit is not
# enough here: two calls on one parent within a second make one identical
# commit, so a "clobbered" branch would still hold its anchor.
_r_commit() {
    printf '%s\n' "$2" > "$1/$2.txt"
    git -C "$1" add "$2.txt"
    git -C "$1" commit -q -m "commit $2"
}

_head() { git -C "$1" rev-parse HEAD; }

# _r_dangling_commit DIR TAG — the same commit made where no ref reaches it.
# Prints its sha; DIR's branch does not move.
_r_dangling_commit() {
    local branch
    branch="$(git -C "$1" symbolic-ref --short HEAD)"
    git -C "$1" checkout -q --detach
    _r_commit "$1" "$2"
    _head "$1"
    git -C "$1" checkout -q "$branch"
}

# Three lanes with a recorded anchor, one per verdict. Each prints the anchor.
#   _r_ok_lane         the tip descends from it
#   _r_rewritten_lane  it dangles, and a rebase re-applied its patch
#   _r_stranded_lane   it dangles, and the tip is unrelated work
_r_ok_lane() {
    make_lane "$1" "$2"
    _r_commit "$1" anchor-work
    _head "$1"
    _r_commit "$1" later-work
}
_r_rewritten_lane() {
    local anchor
    make_lane "$1" "$2"
    anchor="$(_r_dangling_commit "$1" anchor-work)"
    _r_commit "$1" base-moves-on
    git -C "$1" cherry-pick "$anchor" >/dev/null 2>&1
    printf '%s' "$anchor"
}
_r_stranded_lane() {
    make_lane "$1" "$2"
    _r_dangling_commit "$1" anchor-work
    _r_commit "$1" foreign-tip
}

_dangles() {
    git -C "$1" cat-file -e "$2^{commit}" || return 1
    ! git -C "$1" merge-base --is-ancestor "$2" HEAD
}

# _row LANE — LANE's table row in $OUT; fails when there is none.
_row() { grep "^lane=$1 " <<<"$OUT"; }

# _row_has LANE FIELD — FIELD is a whole `key=value`, or several in order.
_row_has() { grep -qE " $2( |\$)" <<<"$(_row "$1")"; }

# _row_value LANE KEY — KEY's value on LANE's table row in $OUT.
_row_value() { _row "$1" | tr ' ' '\n' | sed -n "s/^$2=//p"; }

# _warns LANE TEXT — a stderr line about LANE's plan contains TEXT.
_warns() {
    local line
    line="$(grep -F "lane=$1: plan_sync=" <<<"$ERR_OUT")" || return 1
    [[ "$line" == *"$2"* ]]
}

# _warns_nothing_about LANE — no stderr line names LANE and its plan.
_warns_nothing_about() { ! grep -qE "lane=$1:.*plan" <<<"$ERR_OUT"; }

_occupancy_partition_holds() {
    _partition_holds \
        "$(_headroom_field "$OUT" resident)" "$(_headroom_field "$OUT" live)" \
        "$(_headroom_field "$OUT" pinned)" "$(_headroom_field "$OUT" quarantined)" \
        "$(_headroom_field "$OUT" free)"
}

_all_equal() {
    local value
    for value in "${@:2}"; do
        [ "$value" = "$1" ] || return 1
    done
}

# ──────────────────────────────────────────────────────────────────────────────
# Block R — the plan_sync column
# ──────────────────────────────────────────────────────────────────────────────
# `-` (nothing recorded yet) and UNKNOWN (could not evaluate) are never merged:
# the first is most of a healthy pool, and would bury the second.
echo ""
echo "--- Block R: plan_sync, the plan's last done commit against HEAD ---"

R_MOUNT="$_POOLS/r"
mkdir -p "$R_MOUNT"

R_OK_ANCHOR="$(_r_ok_lane "$R_MOUNT/_lane-ok" task/9001)"
make_plan "$R_MOUNT/_lane-ok" 9001 "step:step-1:done:${R_OK_ANCHOR:0:10}" "step:step-2:pending:"

R_STRANDED_ANCHOR="$(_r_stranded_lane "$R_MOUNT/_lane-stranded" task/9002)"
make_plan "$R_MOUNT/_lane-stranded" 9002 \
    "step:step-1:done:${R_STRANDED_ANCHOR:0:10}" "step:step-2:pending:"
assert "R2a/R2b: the stranded fixture's anchor is PRESENT and NOT an ancestor of HEAD (the clobber)" \
    _dangles "$R_MOUNT/_lane-stranded" "$R_STRANDED_ANCHOR"

make_lane "$R_MOUNT/_lane-noplan" "task/9003"

# The normal pre-architect shape: .task/plan.json links to a plan not written yet.
make_lane "$R_MOUNT/_lane-dangling" "task/9004"
mkdir -p "$R_MOUNT/_lane-dangling/.task"
ln -s "$R_MOUNT/no-task-meta/plan.json" "$R_MOUNT/_lane-dangling/.task/plan.json"
assert "R4a: the dangling-symlink fixture's link exists but its target does not" \
    test -L "$R_MOUNT/_lane-dangling/.task/plan.json" -a ! -e "$R_MOUNT/_lane-dangling/.task/plan.json"

run_helper --mount "$R_MOUNT"

assert "R0: exit 0" test "$RC" -eq 0
assert "R1/R31c: an anchor that IS an ancestor of HEAD reports plan_sync=OK" \
    _row_has _lane-ok plan_sync=OK
assert "R2/R31/R31b: a present-but-unreachable anchor reports plan_sync=STRANDED (the esc-5866-8 signature), not REWRITTEN" \
    _row_has _lane-stranded plan_sync=STRANDED
assert "R3/R3b: a lane with no .task/ dir reports plan_sync=- (the sentinel, NOT UNKNOWN)" \
    _row_has _lane-noplan plan_sync=-
assert "R4/R4b: a DANGLING plan symlink reports plan_sync=- and never crashes" \
    _row_has _lane-dangling plan_sync=-

# ── R5-R7 — a failure to evaluate is never reported as evidence of a clobber ──
R5_MOUNT="$_POOLS/r5"
mkdir -p "$R5_MOUNT"

make_lane "$R5_MOUNT/_lane-truncated" "task/9005"
make_plan_raw "$R5_MOUNT/_lane-truncated" '{"task_id": "9005", "steps": [{"id": "step-1", "status": "done", "com'
make_lane "$R5_MOUNT/_lane-notjson" "task/9006"
make_plan_raw "$R5_MOUNT/_lane-notjson" 'this file is not json at all'

# Well-formed hex that names nothing: merge-base fails here too, so a script
# that tested ancestry alone would report a data loss that never happened.
make_lane "$R5_MOUNT/_lane-absent" "task/9007"
make_plan "$R5_MOUNT/_lane-absent" 9007 "step:step-1:done:deadbeef0123"
assert "R6a: the absent-anchor fixture's commit really is absent from the object DB" \
    bash -c '! git -C "$1" cat-file -e "deadbeef0123^{commit}" 2>/dev/null' _ "$R5_MOUNT/_lane-absent"

make_lane "$R5_MOUNT/_lane-allpending" "task/9008"
make_plan "$R5_MOUNT/_lane-allpending" 9008 "prereq:pre-1:pending:" "step:step-1:pending:"
make_lane "$R5_MOUNT/_lane-emptytask" "task/9009"
mkdir -p "$R5_MOUNT/_lane-emptytask/.task"

run_helper --mount "$R5_MOUNT"

assert "R5a: exit 0 with corrupt plan records in the pool (degrades, never aborts)" test "$RC" -eq 0
assert "R5b: a TRUNCATED plan record reports plan_sync=UNKNOWN" \
    _row_has _lane-truncated plan_sync=UNKNOWN
assert "R5c: a not-JSON plan record reports plan_sync=UNKNOWN" \
    _row_has _lane-notjson plan_sync=UNKNOWN
assert "R5d: HEADROOM still reports every resident despite the corrupt records" \
    test "$(_headroom_field "$OUT" resident)" = 5
assert "R5e: the partition identity still holds with corrupt records present" \
    _occupancy_partition_holds
assert "R6b/R6c: an ABSENT anchor object reports plan_sync=UNKNOWN, never STRANDED" \
    _row_has _lane-absent plan_sync=UNKNOWN
assert "R20d: an ABSENT anchor object warns with the anchor-object-absent:<sha> cause" \
    _warns _lane-absent "plan_sync=UNKNOWN (anchor-object-absent:deadbeef0123)"
assert "R7a/R7b: an all-pending plan reports plan_sync=- (nothing recorded yet), not UNKNOWN" \
    _row_has _lane-allpending plan_sync=-
assert "R7c: a .task/ dir holding no plan.json reports plan_sync=-" \
    _row_has _lane-emptytask plan_sync=-

# ── R8-R10 — which entry is the anchor, and how it is read ────────────────────
R8_MOUNT="$_POOLS/r8"
mkdir -p "$R8_MOUNT"

# R8a — the LAST done entry is unreachable while the earlier ones are not.
make_lane "$R8_MOUNT/_lane-lastdone" "task/9010"
_r_commit "$R8_MOUNT/_lane-lastdone" pre-work
R8_PRE="$(_head "$R8_MOUNT/_lane-lastdone")"
_r_commit "$R8_MOUNT/_lane-lastdone" step-one-work
R8_STEP1="$(_head "$R8_MOUNT/_lane-lastdone")"
R8_STEP2="$(_r_dangling_commit "$R8_MOUNT/_lane-lastdone" step-two-work)"
_r_commit "$R8_MOUNT/_lane-lastdone" foreign-tip
make_plan "$R8_MOUNT/_lane-lastdone" 9010 \
    "prereq:pre-1:done:${R8_PRE:0:10}" "step:step-1:done:${R8_STEP1:0:10}" \
    "step:step-2:done:${R8_STEP2:0:10}" "step:step-3:pending:"
assert "R8a-fix: the earlier done commits ARE ancestors of the tip" \
    git -C "$R8_MOUNT/_lane-lastdone" merge-base --is-ancestor "$R8_STEP1" HEAD

# R8b — the mirror: only an EARLIER done entry is unreachable.
make_lane "$R8_MOUNT/_lane-firstdone" "task/9011"
R8_ORPHAN="$(_r_dangling_commit "$R8_MOUNT/_lane-firstdone" orphan-prereq)"
_r_commit "$R8_MOUNT/_lane-firstdone" reachable-step-one
make_plan "$R8_MOUNT/_lane-firstdone" 9011 \
    "prereq:pre-1:done:${R8_ORPHAN:0:10}" \
    "step:step-1:done:$(_head "$R8_MOUNT/_lane-firstdone")"
assert "R8b-fix: the EARLIER prereq commit is present but unreachable (so a scan-all impl would say STRANDED)" \
    _dangles "$R8_MOUNT/_lane-firstdone" "$R8_ORPHAN"

# R9, R10c — prose that names the parsed keys, or a sha, is not a field. Each
# bogus sha names nothing, so adopting it would read UNKNOWN.
R9_ANCHOR="$(_r_ok_lane "$R8_MOUNT/_lane-escaped" task/9012)"
make_plan_raw "$R8_MOUNT/_lane-escaped" '{"task_id": "9012", "prerequisites": [], "steps": [
  {"id": "step-1", "description": "the genuine done step", "status": "done", "commit": "'"$R9_ANCHOR"'"},
  {"id": "step-2", "description": "prose: \"status\": \"done\", \"commit\": \"deadbeef0123\"", "status": "pending", "commit": null}
]}'
R10_PREFIX="$(_r_ok_lane "$R8_MOUNT/_lane-committed-prefix" task/9014)"
make_plan_raw "$R8_MOUNT/_lane-committed-prefix" '{"task_id": "9014", "prerequisites": [], "steps": [
  {"id": "step-1", "description": "[COMMITTED deadbeef0123] do the thing", "status": "done", "commit": "'"${R10_PREFIX:0:10}"'"}
]}'

R10_FULL="$(_r_ok_lane "$R8_MOUNT/_lane-fullsha" task/9013)"
make_plan "$R8_MOUNT/_lane-fullsha" 9013 "step:step-1:done:$R10_FULL"

run_helper --mount "$R8_MOUNT"

assert "R8-0: exit 0" test "$RC" -eq 0
assert "R8a/R10b: the anchor is the plan-order-LAST done entry, recorded as 10 characters (a trailing pending entry does not shadow it)" \
    _row_has _lane-lastdone plan_sync=STRANDED
assert "R8b: exactly ONE ancestor test is performed — an earlier unreachable done entry does not make the lane STRANDED" \
    _row_has _lane-firstdone plan_sync=OK
assert "R9/R9b: escaped key text inside a description is NOT parsed as a real field (verdict stays OK)" \
    _row_has _lane-escaped plan_sync=OK
assert "R10a: a FULL 40-char recorded sha resolves (mark_step_committed's own width)" \
    _row_has _lane-fullsha plan_sync=OK
assert "R10c: a [COMMITTED <sha>] description prefix is not mistaken for the commit field" \
    _row_has _lane-committed-prefix plan_sync=OK

# ── R30-R33 — REWRITTEN against STRANDED, by patch equivalence ────────────────
# A rebase rewrites every recorded sha and keeps every patch, so an unreachable
# anchor is the steady state of a healthy pool, not evidence of lost work.
R30_MOUNT="$_POOLS/r30"
mkdir -p "$R30_MOUNT"

R30_ANCHOR="$(_r_rewritten_lane "$R30_MOUNT/_lane-rewritten" task/9015)"
make_plan "$R30_MOUNT/_lane-rewritten" 9015 "step:step-1:done:${R30_ANCHOR:0:10}" "step:step-2:pending:"
assert "R30-fix-a: the rebased fixture's anchor is present but NOT an ancestor (R2's exact shape)" \
    _dangles "$R30_MOUNT/_lane-rewritten" "$R30_ANCHOR"
assert "R30-fix-b: the rebased fixture's patch really was re-applied on the tip (cherry-pick succeeded)" \
    git -C "$R30_MOUNT/_lane-rewritten" cat-file -e "HEAD:anchor-work.txt"

# R32 — a root commit has no parent to diff against.
make_lane "$R30_MOUNT/_lane-rootanchor" "main"
R32_ROOT="$(_head "$R30_MOUNT/_lane-rootanchor")"
git -C "$R30_MOUNT/_lane-rootanchor" checkout -q --orphan "task/9016"
_r_commit "$R30_MOUNT/_lane-rootanchor" unrelated-root
make_plan "$R30_MOUNT/_lane-rootanchor" 9016 "step:step-1:done:${R32_ROOT:0:10}"
assert "R32-fix: the root-commit anchor is present and not an ancestor of HEAD" \
    _dangles "$R30_MOUNT/_lane-rootanchor" "$R32_ROOT"

# R33 — git cherry skips a merge and prints its side commit instead, marked +.
make_lane "$R30_MOUNT/_lane-mergeanchor" "task/9017"
_r_commit "$R30_MOUNT/_lane-mergeanchor" merge-base-work
R33_BASE="$(_head "$R30_MOUNT/_lane-mergeanchor")"
R33_SIDE="$(_r_dangling_commit "$R30_MOUNT/_lane-mergeanchor" side-work)"
git -C "$R30_MOUNT/_lane-mergeanchor" merge -q --no-ff "$R33_SIDE" -m "merge side work"
R33_MERGE="$(_head "$R30_MOUNT/_lane-mergeanchor")"
git -C "$R30_MOUNT/_lane-mergeanchor" reset -q --hard "$R33_BASE"
make_plan "$R30_MOUNT/_lane-mergeanchor" 9017 "step:step-1:done:${R33_MERGE:0:10}"
assert "R33-fix: a merge anchor makes the raw discriminator print one leading-+ line naming a NON-anchor sha" \
    test "$(git -C "$R30_MOUNT/_lane-mergeanchor" cherry HEAD "$R33_MERGE" "$R33_MERGE^")" = "+ $R33_SIDE"

run_helper --mount "$R30_MOUNT"

assert "R30-0: exit 0" test "$RC" -eq 0
assert "R30/R30b: a REBASED anchor (equivalent patch present in HEAD) reports plan_sync=REWRITTEN, never STRANDED" \
    _row_has _lane-rewritten plan_sync=REWRITTEN
assert "R32/R32b: a ROOT-COMMIT anchor reports plan_sync=UNKNOWN, never STRANDED (the discriminator cannot be evaluated)" \
    _row_has _lane-rootanchor plan_sync=UNKNOWN
assert "R33/R33b: a MERGE-COMMIT anchor reports plan_sync=UNKNOWN, never STRANDED" \
    _row_has _lane-mergeanchor plan_sync=UNKNOWN
assert "R20e: an UNDECIDABLE equivalence warns with the equivalence-undecidable:<sha> cause" \
    _warns _lane-mergeanchor "plan_sync=UNKNOWN (equivalence-undecidable:${R33_MERGE:0:10})"
assert "R20f: an UNDECIDABLE equivalence is never dressed up as a strand accusation" \
    bash -c '! grep "lane=_lane-mergeanchor:" <<<"$1" | grep -qiE "strand|repair"' _ "$ERR_OUT"

# ──────────────────────────────────────────────────────────────────────────────
# Block R11-R15 — the HEADROOM counters, over one lane per verdict, in both formats
# ──────────────────────────────────────────────────────────────────────────────
echo ""
echo "--- Block R11-R15: plan_* counters, and --format json agrees with the table ---"

R11_MOUNT="$_POOLS/r11"
mkdir -p "$R11_MOUNT"

R11_OK="$(_r_ok_lane "$R11_MOUNT/_lane-c-ok" task/9020)"
make_plan "$R11_MOUNT/_lane-c-ok" 9020 "step:step-1:done:${R11_OK:0:10}"
R11_RW="$(_r_rewritten_lane "$R11_MOUNT/_lane-c-rewritten" task/9021)"
make_plan "$R11_MOUNT/_lane-c-rewritten" 9021 "step:step-1:done:${R11_RW:0:10}"
R11_STR="$(_r_stranded_lane "$R11_MOUNT/_lane-c-stranded" task/9022)"
make_plan "$R11_MOUNT/_lane-c-stranded" 9022 "step:step-1:done:${R11_STR:0:10}"
make_lane "$R11_MOUNT/_lane-c-unknown" "task/9023"
_r_commit "$R11_MOUNT/_lane-c-unknown" unknown-work
make_plan_raw "$R11_MOUNT/_lane-c-unknown" 'not json at all'
# R12b's control: what the classifier reads is the same as for the stranded lane.
make_lane "$R11_MOUNT/_lane-c-none" "task/9024"
_r_commit "$R11_MOUNT/_lane-c-none" none-work

_PLAN_COUNTERS=(plan_stranded plan_unknown plan_rewritten plan_mismatch)

# _counts_its_rows KEY FIELD — HEADROOM KEY is the number of rows carrying FIELD,
# and there is at least one.
_counts_its_rows() {
    local rows
    rows="$(grep -cE "^lane=.* $2( |\$)" <<<"$OUT")" || return 1
    [ "$(_headroom_field "$OUT" "$1")" = "$rows" ]
}
_plan_counters_in_table() {
    local key
    for key in "${_PLAN_COUNTERS[@]}"; do
        printf '%s=%s ' "$key" "$(_headroom_field "$OUT" "$key")"
    done
}

run_helper --mount "$R11_MOUNT"

assert "R11-0: exit 0" test "$RC" -eq 0
assert "R11a/R11d: HEADROOM plan_stranded equals the number of STRANDED rows" \
    _counts_its_rows plan_stranded plan_sync=STRANDED
assert "R11b: HEADROOM plan_unknown equals the number of UNKNOWN rows" \
    _counts_its_rows plan_unknown plan_sync=UNKNOWN
assert "R11c/R11e: HEADROOM plan_rewritten equals the number of REWRITTEN rows" \
    _counts_its_rows plan_rewritten plan_sync=REWRITTEN
assert "R12a: the normative partition identity still holds with the new cross-cuts present" \
    _occupancy_partition_holds
assert "R12b/R12c: a STRANDED lane's classification is IDENTICAL to its otherwise-identical unflagged twin's (ref integrity is orthogonal to occupancy)" \
    _all_equal PRESERVED-OK \
    "$(_row_value _lane-c-stranded classification)" "$(_row_value _lane-c-none classification)"
assert "R13a/R13b/R13c: the new counters come AFTER budget_gib on a HEADROOM line that still BEGINS resident= (appended, never interposed)" \
    grep -qE '^HEADROOM resident=.* budget_gib=[0-9]+ plan_stranded=' <<<"$OUT"

assert "R19a: a STRANDED lane warns on stderr, naming the lane, the anchor entry id and the anchor commit" \
    _warns _lane-c-stranded "(step-1 @ ${R11_STR:0:10})"
assert "R19b: the STRANDED warning tells the operator NOT to auto-repair the ref" \
    _warns _lane-c-stranded "Do not auto-repair the ref"
assert "R19b2: the STRANDED warning points at the HEADROOM counter (A3/A5 shape)" \
    _warns _lane-c-stranded "See HEADROOM plan_stranded."
assert "R19b3: the STRANDED warning does not claim the work is lost: a conflict-resolved rebase and an unfinished one read the same" \
    _warns _lane-c-stranded "or a rebase resolved a conflict in it and changed its diff, or a rebase is still in progress and HEAD is detached from the branch."
assert "R19c: a REWRITTEN lane emits NO per-lane warning (counter-only — it is the expected steady state)" \
    _warns_nothing_about _lane-c-rewritten
assert "R19d: an OK lane and a lane with no plan emit no plan warning either" \
    _warns_nothing_about "_lane-c-(ok|none)"
assert "R20a: an UNPARSEABLE plan record warns, naming its cause verbatim" \
    _warns _lane-c-unknown "plan_sync=UNKNOWN (unparseable-record)"
assert "R20a: ...and quotes the reader's own message" \
    _warns _lane-c-unknown "Reader stderr: \"read_plan_record.py: $R11_MOUNT/_lane-c-unknown/.task/plan.json: "
assert "R20b: the UNKNOWN warning points at HEADROOM plan_unknown" \
    _warns _lane-c-unknown "See HEADROOM plan_unknown."
assert "R20c: the STRANDED and UNKNOWN warnings are textually distinguishable (triage is not sent to the wrong place)" \
    bash -c '! grep "lane=_lane-c-unknown:" <<<"$1" | grep -qi strand' _ "$ERR_OUT"

R11_COUNTERS_IN_TABLE="$(_plan_counters_in_table)"
R11_STRANDED_IN_TABLE="$(_row_value _lane-c-stranded plan_sync)"
R11_REWRITTEN_IN_TABLE="$(_row_value _lane-c-rewritten plan_sync)"

run_helper --mount "$R11_MOUNT" --format json
assert "R14-0: exit 0 (json format)" test "$RC" -eq 0
assert "R14: each lane object carries plan_sync and the headroom object carries the plan_* counters, agreeing with the rows" \
    _py_json_check "$OUT" -c '
import json, sys
report = json.load(sys.stdin)
headroom = report["headroom"]
verdicts = {lane["lane"]: lane["plan_sync"] for lane in report["lanes"]}
assert verdicts == dict(arg.split("=") for arg in sys.argv[1:]), verdicts
for verdict in ("STRANDED", "UNKNOWN", "REWRITTEN"):
    counted = headroom["plan_" + verdict.lower()]
    assert counted == list(verdicts.values()).count(verdict) == 1, (verdict, headroom)
occupied = sum(headroom[key] for key in ("live", "pinned", "quarantined", "free"))
assert headroom["resident"] == occupied, headroom
' _lane-c-ok=OK _lane-c-rewritten=REWRITTEN _lane-c-stranded=STRANDED _lane-c-unknown=UNKNOWN _lane-c-none=-
_json_plan_sync() {
    _py_json_check "$OUT" -c '
import json, sys
print(next(lane["plan_sync"] for lane in json.load(sys.stdin)["lanes"] if lane["lane"] == sys.argv[1]))' "$1"
}
assert "R15a: the STRANDED lane's verdict is identical in the table and in JSON" \
    _all_equal STRANDED "$R11_STRANDED_IN_TABLE" "$(_json_plan_sync _lane-c-stranded)"
assert "R15b: the REWRITTEN lane's verdict is identical in the table and in JSON" \
    _all_equal REWRITTEN "$R11_REWRITTEN_IN_TABLE" "$(_json_plan_sync _lane-c-rewritten)"
assert "R15c: the plan_* counters are identical in the table and in JSON" \
    _py_json_check "$OUT" -c '
import json, sys
headroom = json.load(sys.stdin)["headroom"]
in_json = " ".join("%s=%d" % (key, headroom[key]) for key in sys.argv[2:])
assert in_json == sys.argv[1].strip(), (in_json, sys.argv[1])
' "$R11_COUNTERS_IN_TABLE" "${_PLAN_COUNTERS[@]}"

# ──────────────────────────────────────────────────────────────────────────────
# Block R16-R18 — the plan_task column
# ──────────────────────────────────────────────────────────────────────────────
# A second signature: plan_sync sees a branch whose TIP was clobbered, plan_task
# a lane checked out on another task's branch.
echo ""
echo "--- Block R16-R18: plan_task, the plan's task against the lane's branch ---"

R16_MOUNT="$_POOLS/r16"
mkdir -p "$R16_MOUNT"

_bound_lane() {
    local anchor
    anchor="$(_r_ok_lane "$1" "$2")"
    make_plan "$1" "$3" "step:step-1:done:${anchor:0:10}"
}
_bound_lane "$R16_MOUNT/_lane-bind-ok" "task/5866" 5866
_bound_lane "$R16_MOUNT/_lane-bind-bad" "task/5632" 5866
_bound_lane "$R16_MOUNT/_lane-bind-detached" "DETACH" 5866
_bound_lane "$R16_MOUNT/_lane-bind-mainbranch" "main" 5868
make_lane "$R16_MOUNT/_lane-bind-noplan" "task/5867"

run_helper --mount "$R16_MOUNT"

assert "R16-0: exit 0" test "$RC" -eq 0
assert "R16: branch task/5866 + plan task_id 5866 reports plan_task=MATCH" \
    _row_has _lane-bind-ok plan_task=MATCH
assert "R17/R17b: a lane on task/5632 whose plan says 5866 reports plan_task=MISMATCH beside plan_sync=OK (the two signals are INDEPENDENT)" \
    _row_has _lane-bind-bad "plan_sync=OK plan_task=MISMATCH"
assert "R18a/R18d: a DETACHED lane reports plan_task=-, not MISMATCH (no branch-derived id to compare)" \
    _row_has _lane-bind-detached plan_task=-
assert "R18b/R18d: a lane with no plan reports plan_task=-" \
    _row_has _lane-bind-noplan plan_task=-
assert "R18c/R18d: a lane on a non-task/ branch reports plan_task=-" \
    _row_has _lane-bind-mainbranch plan_task=-
assert "R18e/R18f: HEADROOM plan_mismatch equals the number of MISMATCH rows" \
    _counts_its_rows plan_mismatch plan_task=MISMATCH
assert "R18g: plan_mismatch is a cross-cut too — the occupancy partition is untouched" \
    _occupancy_partition_holds

# ──────────────────────────────────────────────────────────────────────────────
# Block R21 — finding a stranded lane changes nothing
# ──────────────────────────────────────────────────────────────────────────────
# The dangling commits and the plan are the evidence a recovery needs.
echo ""
echo "--- Block R21: a run that reports STRANDED is read-only ---"

R21_MOUNT="$_POOLS/r21"
mkdir -p "$R21_MOUNT"
R21_ANCHOR="$(_r_stranded_lane "$R21_MOUNT/_lane-ro-stranded" task/9030)"
make_plan "$R21_MOUNT/_lane-ro-stranded" 9030 "step:step-1:done:${R21_ANCHOR:0:10}"
make_lane "$R21_MOUNT/_lane-ro-noplan" "task/9031"
make_lane "$R21_MOUNT/_lane-ro-dangling" "task/9032"
mkdir -p "$R21_MOUNT/_lane-ro-dangling/.task"
ln -s "$R21_MOUNT/no-task-meta/plan.json" "$R21_MOUNT/_lane-ro-dangling/.task/plan.json"

R21_PLAN="$R21_MOUNT/_lane-ro-stranded/.task/plan.json"
_r21_refs() { git -C "$R21_MOUNT/_lane-ro-stranded" show-ref --head; }
_r21_plan() { stat -c '%y %s' "$R21_PLAN"; cat "$R21_PLAN"; }
_r21_files() { find "$R21_MOUNT" -name .git -prune -o -printf '%P %y %l\n' | sort; }
R21_REFS_BEFORE="$(_r21_refs)"
R21_PLAN_BEFORE="$(_r21_plan)"
R21_FILES_BEFORE="$(_r21_files)"

run_helper --mount "$R21_MOUNT"

assert "R21-0: exit 0" test "$RC" -eq 0
assert "R21-fix: the read-only fixture really did trip the detector (else this proves nothing)" \
    _row_has _lane-ro-stranded plan_sync=STRANDED
assert "R21a: no ref was created, moved or deleted by the audit" \
    test "$(_r21_refs)" = "$R21_REFS_BEFORE"
assert "R21b/R21c: the plan record's BYTES, mtime and size are unchanged" \
    test "$(_r21_plan)" = "$R21_PLAN_BEFORE"
assert "R21d/R21e: a lane with NO .task/ dir still has none, and a DANGLING plan symlink still dangles" \
    test "$(_r21_files)" = "$R21_FILES_BEFORE"

# ──────────────────────────────────────────────────────────────────────────────
# Block Y3 — a host without python3
# ──────────────────────────────────────────────────────────────────────────────
echo ""
echo "--- Block Y3: python3 absent from the audit's PATH ---"

# The host's own commands minus python*. A name in both dirs is linked once.
Y_FARM="$_POOLS/path-farm"
mkdir -p "$Y_FARM"
ln -s -t "$Y_FARM" /usr/bin/* /bin/* 2>/dev/null || true
rm -f "$Y_FARM"/python*
assert "Y3: fixture control — python3 is not on the farm PATH" \
    bash -c '! PATH="$1" command -v python3' _ "$Y_FARM"
for y_tool in git flock awk sed df du; do
    assert "Y3: fixture control — $y_tool is on the farm PATH" test -x "$Y_FARM/$y_tool"
done

Y3_MOUNT="$_POOLS/y3"
mkdir -p "$Y3_MOUNT"
Y3_ANCHOR="$(_r_ok_lane "$Y3_MOUNT/_lane-y-plan" task/9043)"
make_plan "$Y3_MOUNT/_lane-y-plan" 9043 "step:step-1:done:${Y3_ANCHOR:0:10}"
make_lane "$Y3_MOUNT/_lane-y-state" task/9044
make_lane_state "$Y3_MOUNT" _lane-y-state assigned 9044
make_lane "$Y3_MOUNT/_lane-y-bare" task/9045

PATH="$Y_FARM" run_helper --mount "$Y3_MOUNT"
assert "Y3: exit 0 with python3 off PATH (degrades, never aborts)" test "$RC" -eq 0
assert "Y3: the plan-carrying lane reports plan_sync=UNKNOWN" \
    _row_has _lane-y-plan plan_sync=UNKNOWN
assert "Y3: ...and stderr names the cause reader-unavailable" \
    _warns _lane-y-plan "plan_sync=UNKNOWN (reader-unavailable)"
assert "Y3: ...and the warning quotes the shell's message naming python3" \
    bash -c 'grep "lane=_lane-y-plan:" <<<"$1" | grep -qE "Reader stderr: \"[^\"]*python3"' _ "$ERR_OUT"
# reify reports UNKNOWN here: its lane-state read needs python3, lib_lane_state.sh does not.
assert "Y3: the lane with an assigned record still reports assigned=ASSIGNED" \
    _row_has _lane-y-state assigned=ASSIGNED
assert "Y3: a lane with no record stays plan_sync=- (the reader is never consulted)" \
    _row_has _lane-y-bare plan_sync=-
assert "Y3: HEADROOM is emitted with plan_unknown=1" \
    test "$(_headroom_field "$OUT" plan_unknown)" = 1
assert "Y3: the partition identity holds" _occupancy_partition_holds

run_helper --mount "$Y3_MOUNT"
assert "Y3: control — on the normal PATH the plan-carrying lane reports plan_sync=OK" \
    _row_has _lane-y-plan plan_sync=OK

# ──────────────────────────────────────────────────────────────────────────────
# Block AA — the producers' own bytes drive the audit
# ──────────────────────────────────────────────────────────────────────────────
# Unmodified copies of the golden records, so a producer change to a field the
# audit reads fails here. The golden plan's shas are in no repo: its verdict is
# anchor-object-absent, and the sha in the cause shows which entry was chosen.
echo ""
echo "--- Block AA: dark-factory's golden records, byte for byte ---"

GOLDEN_DIR="$SCRIPT_DIR/../fixtures/warm_lane_golden"
AA_MOUNT="$_POOLS/aa"
AA_STATE="$AA_MOUNT/.lane-state"
mkdir -p "$AA_STATE"

make_lane "$AA_MOUNT/_lane-aa-golden-plan" task/4242
mkdir -p "$AA_MOUNT/_lane-aa-golden-plan/.task"
cp "$GOLDEN_DIR/plan.json" "$AA_MOUNT/_lane-aa-golden-plan/.task/plan.json"
cp "$GOLDEN_DIR/lane-state.json" "$AA_STATE/_lane-aa-golden-plan.json"
# On main, where the branch names no task: a pin can only come from the record.
make_lane "$AA_MOUNT/_lane-aa-golden-assigned" main
cp "$GOLDEN_DIR/lane-state.json" "$AA_STATE/_lane-aa-golden-assigned.json"
make_lane "$AA_MOUNT/_lane-aa-golden-released" main
cp "$GOLDEN_DIR/lane-state-released.json" "$AA_STATE/_lane-aa-golden-released.json"

read -r AA_PRE1_COMMIT AA_STEP1_COMMIT < <(python3 -I -c '
import json, sys
plan = json.load(open(sys.argv[1]))
print(plan["prerequisites"][0]["commit"], plan["steps"][0]["commit"])' "$GOLDEN_DIR/plan.json")
assert "AA-fix: step-1's commit differs from pre-1's, so a cause naming step-1's commit proves the anchor" \
    test "$AA_PRE1_COMMIT" != "$AA_STEP1_COMMIT"

AA_STATUS_CMD="$_POOLS/aa-status.sh"
printf '%s\n' '#!/usr/bin/env bash' '[ "$1" != 4242 ] || echo in-progress' > "$AA_STATUS_CMD"
chmod +x "$AA_STATUS_CMD"

run_helper --mount "$AA_MOUNT" --status-cmd "$AA_STATUS_CMD"

assert "AA0: exit 0 over the unmodified golden records" test "$RC" -eq 0
assert "AA1: the golden plan reports plan_sync=UNKNOWN (its synthetic anchor is in no repo)" \
    _row_has _lane-aa-golden-plan plan_sync=UNKNOWN
assert "AA2: ...and the cause names step-1's commit: anchor-object-absent:<step-1 commit>" \
    _warns _lane-aa-golden-plan "plan_sync=UNKNOWN (anchor-object-absent:$AA_STEP1_COMMIT)"
assert "AA3: the golden plan's task_id 4242 matches the lane's branch: plan_task=MATCH" \
    _row_has _lane-aa-golden-plan plan_task=MATCH
assert "AA4: the golden ASSIGNED record reports assigned=ASSIGNED and, on main, its pin comes from the record's task_id 4242" \
    _row_has _lane-aa-golden-assigned "assigned=ASSIGNED pin=in-progress"
assert "AA5: the golden RELEASED record reports assigned=RELEASED and is not pinned" \
    _row_has _lane-aa-golden-released "assigned=RELEASED pin=-"
assert "AA6/AA7: HEADROOM state_unknown=0 (every golden record parsed, null fields included)" \
    test "$(_headroom_field "$OUT" state_unknown)" = 0
assert "AA7: HEADROOM plan_unknown=1 (the golden plan, and only it)" \
    test "$(_headroom_field "$OUT" plan_unknown)" = 1

test_summary
