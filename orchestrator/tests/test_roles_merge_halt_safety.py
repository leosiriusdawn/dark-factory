"""Anchor/contract test for the steward's merge-halt safety rule (task 4130).

Sibling of ``test_roles_wait_pattern.py``, ``test_roles_escalation_ladder.py``,
``test_roles_background_warning.py`` and the rest of the ``test_roles_*.py``
family.

THE INCIDENT. The merge queue halts on THREE escalation categories, not two:
``Harness._rehydrate_merge_halt`` gates on ``wip_conflict``,
``unmerged_state`` and ``stash_failed``.  ``stash_failed`` is the
main-checkout-hygiene halt from task 2758 — ``advance_main`` could not park
``project_root``'s dirty tracked WIP.  But the steward's Rule 6, the one
prompt site that tells the escalation handler NEVER to auto-resolve a
working-tree halt, named only the first two.  Task 3870 corrected this same
two-of-three framing twice and it came back a third time, because nothing tied
any prose site to the harness gate: a category added there propagated nowhere.

THE SAFETY CONSEQUENCE, which is why this is a contract test and not a docs
nit.  A steward handed a ``stash_failed`` L1 read a rule that did not cover its
escalation, so it received no prohibition against the single most tempting
"recovery" for a failed stash — running ``git stash`` / ``git stash pop``
against the main checkout.  CLAUDE.md forbids exactly that in any dark-factory
checkout: ``refs/stash`` is ONE ref shared by every worktree in the checkout
(it is not per-worktree), so a pop can apply an unrelated task's WIP into the
tree, and the merge worker's advance path consumes the same stack.  That is
incident 13674d3c68.  The hands-off ``level=1`` re-escalate path was likewise
unstated for the category.

THE FIX'S SHAPE, and why it is a pair of named constants rather than an edit
to the prose in place.  ``test_roles_wait_pattern.py``'s module docstring
states this family's assertion rule: the sanctioned shape is ``SOME_CONSTANT
in ROLES[name].system_prompt``, "never a string literal asserted against a
constant's prose.  The latter has no correctness content in either direction —
it passes on prose reworded to say the opposite and fails on a legitimate
tightening."  Two such literal pins were tried and removed in the task 3607
review; do not reintroduce them and do not "strengthen" one into a regex.  So
``assert 'stash_failed' in STEWARD.system_prompt`` is NOT available, and the
rule had to be lifted into ``MERGE_HALT_SAFETY_RULE`` to give this file
something named to assert against, beside the membership constant.

THE MEMBERSHIP'S SINGLE HOME is
``orchestrator/src/orchestrator/merge_halt_escalation.py::MERGE_HALT_CATEGORIES``,
derived from ``MERGE_HALT_CATEGORY_BY_STATUS`` (task 4838, which retired
``roles.MERGE_HALT_ESCALATION_CATEGORIES`` and the harness's inline set
literal).  The harness gate and every test here import that one object.

Every assertion below is accordingly a containment / identity check against a
named constant, with NO exception.  Two literal token pins were tried here and
removed in the task 4130 review — a destructive-git-command tuple and a
``level=1`` re-escalate tuple, each a hand-written string literal asserted
against ``MERGE_HALT_SAFETY_RULE``'s prose.  Do not reintroduce them, and do
not "strengthen" one into a regex.  What is worth recording is the concrete
evidence, because they were demonstrably non-detecting in BOTH directions:
``'git stash'`` is a substring of the adjacent ``git stash pop`` / ``git stash
drop/clear`` entries, so deleting the standalone ``git stash`` prohibition —
the one that pin's own failure message called "non-negotiable" — left it
PASSING; and ``'level=1'`` carries no polarity, so rewording the rule to say
level=1 is PROHIBITED left the other pin PASSING too.  Symmetrically ``'git
checkout -- .'`` would have FAILED on a reflow that tightens nothing.

The co-travel property those pins were meant to guard needs no assertion of
its own: the prohibition, the category list and the ``level=1`` recourse are
ONE string constant, and ``test_safety_rule_is_spliced_into_steward_prompt``
asserts that whole constant reaches the steward.  Splitting them apart is not
expressible without deleting the constant, which that test already fails on.

THE COHERENCE ANCHOR.  The prose checks above only prove the rule agrees
with the constant; coherence with the SYSTEM is held two ways.  First, the
harness gate and this file share ONE object, ``MERGE_HALT_CATEGORIES``, so the
two cannot drift apart.  Second, ``TestHaltCategoriesAreBehaviourallyLoadBearing``
drives ``Harness._rehydrate_merge_halt`` once per member (plus non-member
controls, ``worktree_rebase_conflict`` among them) and asserts the halt really
is, or is not, restored.  The task 4130 review's source-scrape anchor
(``test_safety_rule_categories_match_the_harness_gate``, which read the gate's
set literal out of ``harness.py``) was retired by task 4838: once the gate
imports the constant there is no literal to scrape, and keeping it would mean
a fourth spelling of the membership.

Sites are cited BY NAME, never by line number.  Every line number in this
task's own brief had already gone stale before the work started, which is the
same drift class the file exists to end.
"""

from __future__ import annotations

import re

import pytest
from escalation.categories import EscalationCategory

# ``harness`` is a pytest FIXTURE (a real Harness wrapping a real
# EscalationQueue); importing it binds it as a module-level name so pytest
# resolves it by name in the behavioural tests below.  Reusing
# ``test_halt_owner``'s fixtures rather than re-deriving them keeps this file's
# behavioural anchor pinned to the SAME setup the halt-owner suite exercises --
# cross-module test-helper imports are established practice here (see
# test_laptop_warm_verify_boundary.py, test_lane_lock_leak_guard.py).
from test_halt_owner import (
    _FakeMergeWorker,
    _make_wip_esc,
)
from test_halt_owner import harness as harness

from orchestrator.agents.roles import MERGE_HALT_SAFETY_RULE, STEWARD
from orchestrator.harness import Harness
from orchestrator.merge_halt_escalation import MERGE_HALT_CATEGORIES

pytestmark = pytest.mark.medium

# ``escalation.categories.EscalationCategory`` is the registered vocabulary,
# enforced at ``EscalationQueue.submit``; the REVERSE checks below bind to it.
_REGISTERED_CATEGORIES: frozenset[str] = frozenset(
    c.value for c in EscalationCategory
)
_SNAKE_CASE_TOKEN_PATTERN = r'\b[a-z][a-z0-9_]*_[a-z0-9]+\b'
_HALT_CATEGORY_SUFFIXES: frozenset[str] = frozenset(
    c.rsplit('_', 1)[1] for c in MERGE_HALT_CATEGORIES
)

# A category the gate does NOT hold, for the negative behavioural case.  Real
# (``orchestrator/src/orchestrator/merge_queue.py`` files it) and deliberately
# merge-adjacent: a category that merely *sounds* unrelated would not
# discriminate a gate that had been widened to "anything merge-ish".
_NON_HALT_CATEGORY = 'verify_host_unreachable'

# The task-worktree conflict category (task 4838): filed by run()'s
# WorktreeConflictError branch, and deliberately outside the halt set.
_WORKTREE_CONFLICT_CATEGORY = 'worktree_rebase_conflict'


def _registered_categories_named_in(text: str) -> set[str]:
    return {
        c for c in _REGISTERED_CATEGORIES
        if re.search(rf'\b{re.escape(c)}\b', text)
    }


def _unregistered_halt_shaped_tokens(text: str) -> set[str]:
    return {
        token for token in re.findall(_SNAKE_CASE_TOKEN_PATTERN, text)
        if token.rsplit('_', 1)[1] in _HALT_CATEGORY_SUFFIXES
        and token not in _REGISTERED_CATEGORIES
    }


def test_merge_halt_constants_are_nonempty() -> None:
    """Both mandated constants are non-empty.

    Mirrors ``test_roles_wait_pattern.py::test_wait_pattern_guidance_is_nonempty``.
    NOT redundant with the containment tests below, though it reads that way:
    the empty string is a substring of every string, so
    ``test_safety_rule_is_spliced_into_steward_prompt`` holds VACUOUSLY if the
    rule is ever emptied, and every per-category containment check degenerates
    the same way against an empty tuple or an empty rule.

    Emptying either constant would therefore pass every other test in this
    file — which is precisely the silent-removal-during-a-prompt-refactor
    regression this family exists to catch.
    """
    assert MERGE_HALT_SAFETY_RULE.strip(), (
        'MERGE_HALT_SAFETY_RULE is empty.  Every containment test in this file '
        'still passes when it is — the empty string is a substring of anything — '
        "so this assertion is the sole guard against the steward's "
        'never-auto-resolve rule being silently dropped in a prompt refactor.'
    )
    assert MERGE_HALT_CATEGORIES, (
        'MERGE_HALT_CATEGORIES is empty.  The per-category '
        'containment test iterates it, so an empty tuple makes that test pass '
        'vacuously while the steward reads a rule naming no categories at all.'
    )


def test_safety_rule_is_spliced_into_steward_prompt() -> None:
    """THE SPLICE: the rule reaches the role that must obey it.

    The sanctioned shape for this family — a named constant asserted to be
    contained in a composed ``system_prompt``.  A refactor that rewrites Rule 6
    inline again, dropping the constant, fails here rather than silently
    restoring the unanchored state this task exists to end.
    """
    assert MERGE_HALT_SAFETY_RULE in STEWARD.system_prompt, (
        "MERGE_HALT_SAFETY_RULE is not spliced into STEWARD's system_prompt. "
        'The steward is the role that handles merge-halt escalations; without '
        'this block it has no prohibition against auto-resolving one with a '
        'destructive git command against the shared main checkout.'
    )


def test_every_halt_category_is_named_in_the_safety_rule() -> None:
    """THE FIX: all three halt categories are named, not two of three.

    This is the assertion that fails on today's prose — ``stash_failed`` is
    absent from ``STEWARD.system_prompt`` entirely — and the one that would
    have caught task 3870's second recurrence.  It iterates the named tuple
    rather than hard-coding three strings, so adding a fourth halt category to
    the constant automatically extends the requirement to the rule text.
    """
    missing = sorted(
        category for category in MERGE_HALT_CATEGORIES
        if category not in MERGE_HALT_SAFETY_RULE
    )
    assert missing == [], (
        f'Halt categories missing from MERGE_HALT_SAFETY_RULE: {missing}.  A '
        'steward handed an escalation in an unnamed category reads a rule that '
        'does not cover it, and so receives no prohibition against '
        '"recovering" the main checkout with a destructive git command.  This '
        'is the third recurrence of exactly that gap (task 3870 fixed the '
        'prose twice); name the category in the rule rather than narrowing '
        'MERGE_HALT_CATEGORIES to match the prose.'
    )


def test_safety_rule_names_no_category_outside_the_tuple() -> None:
    """THE REVERSE DIRECTION: no STALE category is left behind in the prose.

    ``test_every_halt_category_is_named_in_the_safety_rule`` is one-directional
    -- it catches a member missing from the prose, but not prose naming a
    member that no longer exists.  Without this test, REMOVING a category from
    the harness gate (the tuple the gate imports) while leaving its name in
    the rule passes every other assertion
    here, and the steward reads a prohibition naming a category that no longer
    exists.  That is the same stale-framing class this file exists to end,
    pointed the other way.

    The scan is every registered ``EscalationCategory`` value, matched
    word-bounded against the prose, so a stale or wrong category of ANY suffix
    is caught.  A misspelt category is not registered and so is invisible
    here; that direction belongs to
    ``test_safety_rule_names_no_unregistered_halt_shaped_token``.
    """
    stale = sorted(
        _registered_categories_named_in(MERGE_HALT_SAFETY_RULE)
        - set(MERGE_HALT_CATEGORIES)
    )
    assert stale == [], (
        f'MERGE_HALT_SAFETY_RULE names registered EscalationCategory value(s) '
        f'{stale} that are not in MERGE_HALT_CATEGORIES '
        f'{sorted(MERGE_HALT_CATEGORIES)}.  Either the category was '
        'dropped from the harness gate and its name is now stale prose in the '
        "steward's rule -- delete it -- or the rule gained a category the gate "
        'does not actually halt on, which tells the steward to hands-off an '
        'escalation that never stops the merge queue.  Or, if neither the gate '
        'nor the rule changed, a newly registered EscalationCategory value '
        'coincides with an identifier or word the rule already uses -- rename '
        'the category or reword the rule.  Do NOT silence this by widening the '
        'tuple; the tuple must equal the gate.'
    )


def test_safety_rule_names_no_unregistered_halt_shaped_token() -> None:
    """THE MISSPELLING DIRECTION: every halt-shaped token is a real category.

    A token is halt-shaped when its final ``_segment`` is the final segment of
    a ``MERGE_HALT_CATEGORIES`` member; that suffix set is derived
    from the tuple, never hand-listed.  A misspelt halt category is otherwise
    invisible to every other check here whenever a correct mention of the same
    category survives elsewhere in the rule.
    """
    unregistered = sorted(_unregistered_halt_shaped_tokens(MERGE_HALT_SAFETY_RULE))
    assert unregistered == [], (
        f'MERGE_HALT_SAFETY_RULE names token(s) {unregistered} shaped like a '
        'merge-halt category -- each shares a final segment with a member of '
        f'{sorted(MERGE_HALT_CATEGORIES)} -- but none is a '
        'registered escalation.categories.EscalationCategory value.  It is '
        'most likely a misspelling the steward would copy into '
        'escalate_blocker(..., category=...), which EscalationQueue.submit '
        'then rejects.  Fix the spelling in the rule.'
    )


def test_registry_scan_finds_a_registered_category_of_any_suffix() -> None:
    text = (
        f'`{_NON_HALT_CATEGORY}` then x{MERGE_HALT_CATEGORIES[0]} '
        f'and {MERGE_HALT_CATEGORIES[1]}y'
    )
    assert _registered_categories_named_in(text) == {_NON_HALT_CATEGORY}


def test_halt_shaped_scan_flags_only_unregistered_spellings() -> None:
    member = MERGE_HALT_CATEGORIES[0]
    head, tail = member.rsplit('_', 1)
    prefixed, doubled = f'x{member}', f'{head}__{tail}'
    text = f'`{prefixed}` `{doubled}` `{member}` project_root'
    assert _unregistered_halt_shaped_tokens(text) == {prefixed, doubled}


class TestHaltCategoriesAreBehaviourallyLoadBearing:
    """THE BEHAVIOURAL ANCHOR: each tuple member really does own a halt.

    The harness gate imports ``MERGE_HALT_CATEGORIES``, the same object this
    class iterates, and these tests pin through BEHAVIOUR that each member
    really re-owns a halt on restart and that a non-member does not.  They are
    the coherence anchor that outlived the task 4130 source-scrape (retired by
    task 4838, see the module docstring).

    Fixtures (``harness``, ``_FakeMergeWorker``, ``_make_wip_esc``) are reused
    from ``test_halt_owner.py``, whose
    ``TestRehydrateMergeHalt::test_rehydrate_restores_from_stash_failed``
    establishes the pattern.  The difference that earns this class its place:
    those tests enumerate categories by hand, so a fourth category added to the
    gate is covered by nothing there.  This one iterates
    ``MERGE_HALT_CATEGORIES``, so a category added to the tuple is
    automatically required to behave like a halt owner.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize('category', MERGE_HALT_CATEGORIES)
    async def test_each_category_restores_the_halt(
        self, harness: Harness, category: str
    ) -> None:
        """A pending level-1 escalation of each member re-owns the halt."""
        worker = _FakeMergeWorker()
        harness._merge_worker = worker  # type: ignore[assignment]
        queue = harness._escalation_queue
        assert queue is not None

        esc = _make_wip_esc(queue, '4130', category=category)

        result = await harness._rehydrate_merge_halt()

        assert result == esc.id, (
            f'A preserved level-1 `{category}` L1 did not re-own the merge '
            f'halt on restart, but `{category}` is in '
            'MERGE_HALT_CATEGORIES -- so the steward is told never '
            'to auto-resolve it on the grounds that it halts the queue, while '
            'the queue does not actually halt for it.  Either the tuple '
            'overstates the gate or the gate lost a category.'
        )
        assert worker.is_wip_halted is True
        assert worker.halt_owner_esc_id == esc.id

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'non_member', [_NON_HALT_CATEGORY, _WORKTREE_CONFLICT_CATEGORY],
    )
    async def test_a_non_member_category_does_not_restore_the_halt(
        self, harness: Harness, non_member: str,
    ) -> None:
        """The negative half: a non-member L1 leaves the queue running.

        Without it the parametrized test above would still pass against a gate
        widened to halt on EVERY level-1 escalation -- which would silently
        turn every unrelated L1 into a full merge-queue stop.

        ``worktree_rebase_conflict`` is the second control (task 4838): a
        conflict inside one task's worktree owns no merge-queue halt, so a
        restart must never promote it to the global halt owner, which is the
        esc-4843-10 trap of 2026-10-21.
        """
        assert non_member not in MERGE_HALT_CATEGORIES, (
            f'`{non_member}` is this test\'s NON-member control and has '
            'become a real halt category.  Pick a different non-member control '
            'rather than deleting this test -- and make sure the new member is '
            "named in the steward's MERGE_HALT_SAFETY_RULE and in "
            "OPERATIONS.md's merge-halt section."
        )

        worker = _FakeMergeWorker()
        harness._merge_worker = worker  # type: ignore[assignment]
        queue = harness._escalation_queue
        assert queue is not None

        _make_wip_esc(queue, '4130', category=non_member)

        result = await harness._rehydrate_merge_halt()

        assert result is None
        assert worker.is_wip_halted is False, (
            f'A pending level-1 `{non_member}` halted the merge queue. '
            'Either the gate has been widened past the categories the steward '
            'is told about, or this control category was added to it -- in '
            'both cases MERGE_HALT_CATEGORIES and '
            'MERGE_HALT_SAFETY_RULE now understate what stops the queue.'
        )
        assert worker.halt_owner_esc_id is None
