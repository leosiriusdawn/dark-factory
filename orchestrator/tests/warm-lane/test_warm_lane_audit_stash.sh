#!/usr/bin/env bash
# orchestrator/tests/warm-lane/test_warm_lane_audit_stash.sh
# warm-lane-audit.sh's report on the shared stash stack: the STASH lines,
# HEADROOM's stash_entries and stash_unknown, and JSON's stash_stack.
#
# Ported from reify tests/infra/test_warm_lane_audit.sh Block S with its case
# labels kept (S1-S10); S11 has no reify counterpart. See README.md "Delta 12".
#
# NEVER POINT A `git stash` IN THIS FILE AT A REAL CHECKOUT. refs/stash is one
# stack shared by every worktree of a repo, so a push or pop there can lose
# another task's work. Every stash here is made in a repo make_lane created
# under mktemp.
#
# Driven by orchestrator/tests/test_warm_lane_bash_suite.py (PORTED_TESTS).

set -euo pipefail

# A git hook exports GIT_DIR and friends, which override `git -C` and would send
# this suite's stashes to the checkout the hook ran in.
unset $(git rev-parse --local-env-vars)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=orchestrator/tests/warm-lane/lib_warm_lane_audit_harness.sh
source "$SCRIPT_DIR/lib_warm_lane_audit_harness.sh"
# shellcheck source=orchestrator/tests/warm-lane/test_helpers.sh
source "$SCRIPT_DIR/test_helpers.sh"
SCRIPT="$WARM_LANE_SCRIPTS_DIR/warm-lane-audit.sh"

echo "=== warm-lane-audit.sh shared stash stack tests ==="

_TMPDIRS=()
cleanup() {
    for d in "${_TMPDIRS[@]+${_TMPDIRS[@]}}"; do rm -rf "$d"; done
}
trap cleanup EXIT

ERR_FILE="$(mktemp /tmp/test-warm-lane-audit-stash-err-XXXXXX)"
_TMPDIRS+=("$ERR_FILE")
_POOLS="$(mktemp -d /tmp/test-warm-lane-audit-stash-XXXXXX)"
_TMPDIRS+=("$_POOLS")

# s_push REPO [MESSAGE] — dirties REPO's README and stashes it.
s_push() {
    printf 'wip\n' >> "$1/README.md"
    git -C "$1" stash push -q ${2:+-m "$2"}
}

# s_store REPO SUBJECT — stores a new stash of REPO under exactly SUBJECT. It
# dirties README first: git drops a store of the commit already on top.
s_store() {
    printf 'wip\n' >> "$1/README.md"
    git -C "$1" stash store -m "$2" "$(git -C "$1" stash create)"
}

# _stash_total N — the STASH summary line reads a MEASURED total of N, and
# HEADROOM agrees.
_stash_total() { _stash_reads "$1" 0; }
# _stash_unmeasured — both say the stack could not be read, and list no entry.
_stash_unmeasured() { _stash_reads 0 1 && ! grep -q '^STASH entry ' <<<"$OUT"; }
_stash_reads() {
    grep -qx "STASH total=$1 unknown=$2" <<<"$OUT" \
        && [ "$(_headroom_field "$OUT" stash_entries)" = "$1" ] \
        && [ "$(_headroom_field "$OUT" stash_unknown)" = "$2" ]
}
_stash_entry() { grep -qxF -- "STASH entry $1" <<<"$OUT"; }

# _warns_unmeasured CAUSE REPO — one stderr line names the field, CAUSE and REPO.
_warns_unmeasured() {
    local line
    line="$(grep -F 'HEADROOM stash_unknown' <<<"$ERR_OUT")" || return 1
    [[ "$line" == *"($1"*"'$2'"* ]]
}

# ──────────────────────────────────────────────────────────────────────────────
# Block S — the shared stash stack
# ──────────────────────────────────────────────────────────────────────────────
echo ""
echo "--- Block S: shared stash stack observability ---"

S_MOUNT="$_POOLS/pool"
S_LANE="$S_MOUNT/_lane-s1"
mkdir -p "$S_MOUNT"
make_lane "$S_LANE" task/5981

run_helper --mount "$S_MOUNT"
assert "S1: exit 0 with an empty stash stack" test "$RC" -eq 0
assert "S1: a measured empty stack reads STASH total=0 unknown=0, and HEADROOM carries both zeros" \
    _stash_total 0
assert "S1: an empty stack emits no per-entry detail lines" \
    bash -c '! grep -q "^STASH entry " <<<"$1"' _ "$OUT"

s_push "$S_LANE" "alpha wip one"
s_push "$S_LANE" $'beta wip\ntwo'
s_push "$S_LANE" 'gamma "quoted" and back\slash'

S_LIST_BEFORE="$(git -C "$S_LANE" stash list)"
S_REFS_BEFORE="$(git -C "$S_LANE" show-ref)"
S_FILES_BEFORE="$(find "$S_LANE" | sort)"
run_helper --mount "$S_MOUNT"
assert "S2: exit 0 with a non-empty stash stack" test "$RC" -eq 0
assert "S2: STASH total=3 unknown=0, and HEADROOM agrees" _stash_total 3
assert "S3: one detail line per entry" \
    test "$(grep -c '^STASH entry ' <<<"$OUT")" = 3
assert "S3: a detail line carries the entry's ref, its branch and its message" \
    _stash_entry "ref=stash@{2} branch=task/5981 message=alpha wip one"
assert "S3: quotes and backslashes in a message are reported verbatim" \
    _stash_entry 'ref=stash@{0} branch=task/5981 message=gamma "quoted" and back\slash'
assert "S4: a message with an embedded newline yields exactly ONE line, flattened" \
    _stash_entry "ref=stash@{1} branch=task/5981 message=beta wip two"
assert "S8: the audit did not mutate the lane's stash stack or any ref" \
    test "$(git -C "$S_LANE" stash list)$(git -C "$S_LANE" show-ref)" = "$S_LIST_BEFORE$S_REFS_BEFORE"
assert "S8: the audit created no new files in the lane" \
    test "$(find "$S_LANE" | sort)" = "$S_FILES_BEFORE"
S_HEADROOM_KEYS="$(sed -n 's/^HEADROOM //p' <<<"$OUT" | sed -E 's/=[0-9]+//g')"
assert "S6: HEADROOM keeps its field order with stash_entries then stash_unknown appended LAST" \
    test "$S_HEADROOM_KEYS" = "resident live pinned quarantined free assigned state_unknown reclaimable leaked leak_unknown divergent_gib free_gib budget_gib plan_stranded plan_unknown plan_rewritten plan_mismatch stash_entries stash_unknown"

run_helper --mount "$S_MOUNT" --format json
assert "S5: json carries headroom.stash_entries plus a sibling per-entry array that repeats no count" \
    _py_json_check "$OUT" -c '
import json, sys
report = json.load(sys.stdin)
assert (report["headroom"]["stash_entries"], report["headroom"]["stash_unknown"]) == (3, 0), report
messages = ["gamma \"quoted\" and back\\slash", "beta wip two", "alpha wip one"]
assert report["stash_stack"] == [
    {"ref": "stash@{%d}" % n, "branch": "task/5981", "message": message}
    for n, message in enumerate(messages)
], report["stash_stack"]'

# S9 — a different count on each side, so the knob cannot pass by coincidence.
S_ALT="$_POOLS/alt"
make_lane "$S_ALT" task/9999
s_push "$S_ALT" "alt-only entry"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_ALT" run_helper --mount "$S_MOUNT"
assert "S9: exit 0 with the knob set" test "$RC" -eq 0
assert "S9: the knob's repo is what gets queried (1, not the lane's 3)" _stash_total 1
assert "S9: the knob's entry message is what is reported" \
    _stash_entry "ref=stash@{0} branch=task/9999 message=alt-only entry"

# S7, S10 — a stack that could not be read must not look like an empty one. S1
# is the measured zero beside these.
S_NOTGIT="$_POOLS/not-a-repo"
mkdir -p "$S_NOTGIT"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_NOTGIT" run_helper --mount "$S_MOUNT"
assert "S7: a non-git stash repo still exits 0" test "$RC" -eq 0
assert "S7: a non-git stash repo reads STASH total=0 unknown=1, and HEADROOM agrees" _stash_unmeasured
assert "S7: a stderr note names stash_unknown, the cause and the queried non-git path" \
    _warns_unmeasured not-a-git-worktree "$S_NOTGIT"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_NOTGIT" run_helper --mount "$S_MOUNT" --format json
assert "S7: json reports headroom.stash_unknown=1, stash_entries=0, stash_stack=[] for a non-git stash repo" \
    _py_json_check "$OUT" -c '
import json, sys
report = json.load(sys.stdin)
assert (report["headroom"]["stash_entries"], report["headroom"]["stash_unknown"]) == (0, 1), report
assert report["stash_stack"] == [], report'

S_EMPTY="$_POOLS/empty"
mkdir -p "$S_EMPTY"
run_helper --mount "$S_EMPTY"
assert "S7: an empty mount (nothing to resolve) still exits 0" test "$RC" -eq 0
assert "S7: an empty mount reads STASH total=0 unknown=1, and HEADROOM agrees" _stash_unmeasured
assert "S7: an empty mount's stderr note names stash_unknown and that no repo was found" \
    _warns_unmeasured no-repo-resolved "<none>"

# S10 — refs/stash names an absent object, so the query itself fails. The two
# preconditions fail here if a future git stops behaving that way.
S_BROKEN="$_POOLS/broken"
make_lane "$S_BROKEN" task/9181
s_push "$S_BROKEN" s10
printf '1111111111111111111111111111111111111111\n' > "$S_BROKEN/.git/refs/stash"
assert "S10 precondition: the corrupt fixture still resolves as a git worktree" \
    git -C "$S_BROKEN" rev-parse --git-dir
assert "S10 precondition: git stash list fails on the corrupt fixture" \
    bash -c '! git -C "$1" stash list' _ "$S_BROKEN"
S_BROKEN_REF_BEFORE="$(cat "$S_BROKEN/.git/refs/stash")"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_BROKEN" run_helper --mount "$S_MOUNT"
assert "S10: a failed stash query still exits 0" test "$RC" -eq 0
assert "S10: a failed stash query reads STASH total=0 unknown=1, and HEADROOM agrees" _stash_unmeasured
assert "S10: a stderr note names stash_unknown, the cause and the queried repo" \
    _warns_unmeasured stash-list-failed:exit= "$S_BROKEN"
assert "S10: the audit did not repair or rewrite refs/stash (A1 read-only)" \
    test "$(cat "$S_BROKEN/.git/refs/stash")" = "$S_BROKEN_REF_BEFORE"

# S11 — the subjects `stash push -m` never writes: a bare push's, and two that
# `stash store` was given. Each of those holds a control character JSON forbids,
# one in the message and one in the branch, where no ref name could hold it.
S_SHAPES="$_POOLS/shapes"
make_lane "$S_SHAPES" task/9200
S_SHAPES_BASE="$(git -C "$S_SHAPES" rev-parse --short HEAD)"
s_store "$S_SHAPES" $'stored\x01by hand'
s_store "$S_SHAPES" $'On a\x01b: hello'
s_push "$S_SHAPES"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_SHAPES" run_helper --mount "$S_MOUNT"
assert "S11: a bare push's WIP subject yields its branch" \
    _stash_entry "ref=stash@{0} branch=task/9200 message=$S_SHAPES_BASE initial"
assert "S11: a subject naming no branch reports branch=- and the whole subject" \
    _stash_entry "ref=stash@{2} branch=- message=stored by hand"
assert "S11: a control character in the branch half is flattened too" \
    _stash_entry "ref=stash@{1} branch=a b message=hello"
REIFY_WARM_LANE_AUDIT_STASH_REPO="$S_SHAPES" run_helper --mount "$S_MOUNT" --format json
assert "S11: a control character in either half leaves the JSON parseable" \
    _py_json_check "$OUT" -c '
import json, sys
assert len(json.load(sys.stdin)["stash_stack"]) == 3'

test_summary
