"""Tests for reconciliation/recon_prose_grammar.py — the recon prose grammar."""

from __future__ import annotations

import json
import sys

import pytest
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared.testing_own_time import run_on_own_time

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]


# ---------------------------------------------------------------------------
# COUNT_SNAPSHOT_RE / is_count_snapshot / strip_snapshot_lines  (task 1547)
# ---------------------------------------------------------------------------


class TestCountSnapshotPrimitives:
    """Tests for COUNT_SNAPSHOT_RE, is_count_snapshot, and strip_snapshot_lines.

    These primitives detect and strip lines that contain count-snapshot text
    (e.g. '1505 done / 148 cancelled tasks') from reconciliation payloads.
    """

    # ------------------------------------------------------------------ #
    # is_count_snapshot — positive fixtures
    # ------------------------------------------------------------------ #

    def test_positive_full_status_snapshot(self):
        """Full status snapshot (pending / in-progress / blocked / deferred / done / cancelled)
        must be detected as a count-snapshot.
        """
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        text = (
            'As of 2026-05-28, project reify has 2 pending / 2 in-progress / '
            '0 blocked / 1 deferred / 1505 done / 148 cancelled tasks'
        )
        assert is_count_snapshot(text) is True, (
            f'Expected is_count_snapshot to return True for full-status snapshot, got False.\n'
            f'text={text!r}'
        )

    def test_positive_partial_snapshot_done_cancelled_total(self):
        """Partial snapshot (done, cancelled, total) must be detected."""
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        text = '...3355 done, 290 cancelled, 3358 total...'
        assert is_count_snapshot(text) is True, (
            f'Expected is_count_snapshot to return True for partial snapshot, got False.\n'
            f'text={text!r}'
        )

    # ------------------------------------------------------------------ #
    # is_count_snapshot — negative fixtures
    # ------------------------------------------------------------------ #

    def test_negative_single_done_mention(self):
        """Single incidental 'done' mention must NOT be detected as a snapshot."""
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        text = 'Task 42 done via commit abc'
        assert is_count_snapshot(text) is False, (
            f'Expected is_count_snapshot to return False for single done mention, got True.\n'
            f'text={text!r}'
        )

    def test_negative_legitimate_temporal_fact(self):
        """Legitimate temporal fact mentioning done in passing must NOT be detected."""
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        text = 'Decision: mark the rollout done once QA signs off'
        assert is_count_snapshot(text) is False, (
            f'Expected is_count_snapshot to return False for legitimate temporal fact, got True.\n'
            f'text={text!r}'
        )

    # ------------------------------------------------------------------ #
    # COUNT_SNAPSHOT_RE — basic contract
    # ------------------------------------------------------------------ #

    def test_count_snapshot_re_case_insensitive(self):
        """is_count_snapshot must match uppercase, lowercase, and mixed-case status words.

        Behavioral assertion replacing the former implementation-detail check on
        COUNT_SNAPSHOT_RE.flags.  Pins the case-insensitivity contract via the
        public function rather than the compiled regex object's attributes.
        """
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        assert is_count_snapshot('1505 DONE / 148 CANCELLED tasks') is True, (
            'is_count_snapshot must match uppercase status words (DONE, CANCELLED)'
        )
        assert is_count_snapshot('1505 done / 148 cancelled tasks') is True, (
            'is_count_snapshot must match lowercase status words (done, cancelled)'
        )
        assert is_count_snapshot('1505 Done / 148 Cancelled tasks') is True, (
            'is_count_snapshot must match mixed-case status words (Done, Cancelled)'
        )

    # ------------------------------------------------------------------ #
    # strip_snapshot_lines — removes only the snapshot line
    # ------------------------------------------------------------------ #

    def test_strip_removes_snapshot_line_preserves_benign(self):
        """strip_snapshot_lines drops the snapshot line and keeps benign lines verbatim."""
        from fused_memory.reconciliation.recon_prose_grammar import strip_snapshot_lines

        block = (
            'Entity summary line A\n'
            'As of 2026-05-28, project reify has 1505 done / 148 cancelled tasks\n'
            'Entity summary line B'
        )
        result_text, count = strip_snapshot_lines(block)

        assert '1505 done' not in result_text, (
            f'Snapshot line must be stripped; got result_text={result_text!r}'
        )
        assert 'Entity summary line A' in result_text, (
            f'"Entity summary line A" must be preserved; got result_text={result_text!r}'
        )
        assert 'Entity summary line B' in result_text, (
            f'"Entity summary line B" must be preserved; got result_text={result_text!r}'
        )
        # Verify order is preserved
        pos_a = result_text.index('Entity summary line A')
        pos_b = result_text.index('Entity summary line B')
        assert pos_a < pos_b, (
            f'"Entity summary line A" must appear before "Entity summary line B" in result; '
            f'got result_text={result_text!r}'
        )
        assert count == 1, (
            f'Expected count=1 (one snapshot line stripped), got count={count}'
        )

    def test_strip_returns_unchanged_text_and_zero_when_no_snapshot(self):
        """strip_snapshot_lines returns (unchanged_text, 0) when no snapshot lines are present."""
        from fused_memory.reconciliation.recon_prose_grammar import strip_snapshot_lines

        block = 'Benign line one\nBenign line two\nNo snapshots here'
        result_text, count = strip_snapshot_lines(block)

        assert result_text == block, (
            f'Text must be unchanged when no snapshot lines present; '
            f'got result_text={result_text!r}'
        )
        assert count == 0, (
            f'Expected count=0 when no snapshot lines stripped, got count={count}'
        )

    # ------------------------------------------------------------------ #
    # is_count_snapshot — negative fixture: incidental two-token sentences
    # ------------------------------------------------------------------ #

    def test_negative_incidental_two_token_no_separator(self):
        """Sentences with two digit+status tokens but no ',' or '/' delimiter must NOT
        be detected as count-snapshots.

        Pins the regex delimiter requirement as intentional: COUNT_SNAPSHOT_RE requires
        at least one ',' or '/' between the two count+status tokens so that natural-
        language sentences like '2 review comments and 3 pending follow-ups' are not
        stripped from context-item or episode payloads.
        """
        from fused_memory.reconciliation.recon_prose_grammar import is_count_snapshot

        assert is_count_snapshot('2 review comments and 3 pending follow-ups') is False, (
            'Incidental two-token sentence without , or / separator must NOT be '
            'classified as a count-snapshot; got True. '
            'The regex delimiter requirement may have been removed.'
        )
        assert is_count_snapshot('1 blocked ticket, please keep 2 pending items') is True, (
            'Sentence with , separator and two tokens must still be detected; '
            'regression check for the delimiter requirement.'
        )


# ---------------------------------------------------------------------------
# PRIOR_STATE_RE / RESULTING_STATE_RE / is_mixed_temporal_framing (task 1950)
# ---------------------------------------------------------------------------


class TestMixedTemporalFraming:
    """Tests for is_mixed_temporal_framing() in recon_prose_grammar.py.

    Detects recon-stage temporal_facts writes that mix PRIOR/superseded-state
    framing (was, previously, no longer, ...) with RESULTING/current-state
    framing (now, currently, ...) in a single write — the "was X, now Y"
    transition-prose shape that causes Graphiti extraction to emit both
    fragments as co-current, self-contradictory edges (task 1950 incident:
    episode 8e2cec60, edges 8fb94dc2 stale + 5d080132 accurate).
    """

    # ------------------------------------------------------------------ #
    # is_mixed_temporal_framing — positive fixtures (mixed framing → True)
    # ------------------------------------------------------------------ #

    def test_positive_incident_shape_previously_now(self):
        """The task-1950 incident shape (previously ... now ...) must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = (
            'BillingService.run_billing previously used BillingConfig with static '
            'defaults; it now overlays governed own_use_rate_pence_per_kwh onto the '
            'BillingConfig'
        )
        assert is_mixed_temporal_framing(text) is True, (
            f'Expected is_mixed_temporal_framing to return True for the incident '
            f'previously+now shape, got False.\ntext={text!r}'
        )

    def test_positive_was_now(self):
        """A 'was ... now ...' transition must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = 'The runner was using static defaults but now applies the governed overlay'
        assert is_mixed_temporal_framing(text) is True, (
            f'Expected is_mixed_temporal_framing to return True for a was+now shape, '
            f'got False.\ntext={text!r}'
        )

    def test_positive_no_longer_currently(self):
        """A 'no longer ... currently ...' transition must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = 'X no longer uses static defaults; it currently overlays the governed rate'
        assert is_mixed_temporal_framing(text) is True, (
            f'Expected is_mixed_temporal_framing to return True for a no longer+currently '
            f'shape, got False.\ntext={text!r}'
        )

    # ------------------------------------------------------------------ #
    # is_mixed_temporal_framing — negative fixtures (must return False)
    # ------------------------------------------------------------------ #

    def test_negative_resulting_state_only(self):
        """Resulting-state-only prose (no prior marker) must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = (
            'BillingService.run_billing overlays governed own_use_rate_pence_per_kwh '
            'onto the BillingConfig'
        )
        assert is_mixed_temporal_framing(text) is False, (
            f'Expected is_mixed_temporal_framing to return False for resulting-state-only '
            f'prose, got True.\ntext={text!r}'
        )

    def test_negative_single_framed_problem_only(self):
        """Problem-only prose in the present tense (no prior marker, no 'now') must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = 'BillingService.run_billing uses BillingConfig with static defaults'
        assert is_mixed_temporal_framing(text) is False, (
            f'Expected is_mixed_temporal_framing to return False for single-framed '
            f'problem-only prose, got True.\ntext={text!r}'
        )

    def test_negative_count_snapshot_no_transition_markers(self):
        """A count-snapshot line with no transition markers must NOT fire.

        Pins that is_mixed_temporal_framing is an independent detector from
        is_count_snapshot — a snapshot line with no prior/resulting markers
        must not be misclassified as mixed framing.
        """
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = 'As of 2026-07-01: project dark_factory has 3 blocked, 18 done'
        assert is_mixed_temporal_framing(text) is False, (
            f'Expected is_mixed_temporal_framing to return False for a count-snapshot '
            f'line without transition markers, got True.\ntext={text!r}'
        )

    def test_negative_innocuous_single_now(self):
        """A lone resulting-state marker with no prior marker must NOT fire (fail-open
        under-firing by design — see design decision in plan.json).
        """
        from fused_memory.reconciliation.recon_prose_grammar import is_mixed_temporal_framing

        text = 'The config is now validated at load'
        assert is_mixed_temporal_framing(text) is False, (
            f'Expected is_mixed_temporal_framing to return False for an innocuous '
            f'single-"now" fact with no prior marker, got True.\ntext={text!r}'
        )


# ---------------------------------------------------------------------------
# is_batch_plan_framing (task 2022)
# ---------------------------------------------------------------------------


class TestIsBatchPlanFraming:
    """Tests for is_batch_plan_framing() in recon_prose_grammar.py.

    Detects batch-queue / decompose-and-queue plan-episode content — a batch-
    queue/decompose marker (queued/queue/decomposed/decompose/batch) co-
    occurring with a multi-task enumeration (a task-id range like '1985-2002'
    or >=3 enumerated task-id tokens). This is the ingest-time signal for
    episodes like the incident shape (episode 128442e1: 'Merge-queue
    modularization and invariant-enforcement batch were queued together as df
    1985-2002'), whose Graphiti-extracted completion edges must not pollute
    default factual search while most of the batch is still undone.
    """

    # ------------------------------------------------------------------ #
    # is_batch_plan_framing — positive fixtures (batch-plan framing → True)
    # ------------------------------------------------------------------ #

    def test_positive_incident_shape_batch_queued_range(self):
        """The task-2022 incident shape (batch ... queued ... range) must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = (
            'Merge-queue modularization and invariant-enforcement batch were '
            'queued together as df 1985-2002'
        )
        assert is_batch_plan_framing(text) is True, (
            f'Expected is_batch_plan_framing to return True for the incident '
            f'batch+queued+range shape, got False.\ntext={text!r}'
        )

    def test_positive_decompose_and_queue_with_range(self):
        """A 'decomposed into tasks <range> and queued' phrasing must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'PRD decomposed into tasks 1985-2002 and queued'
        assert is_batch_plan_framing(text) is True, (
            f'Expected is_batch_plan_framing to return True for a decompose-and-queue '
            f'range shape, got False.\ntext={text!r}'
        )

    def test_positive_queued_batch_with_enumerated_ids(self):
        """A 'queued ... as a batch' phrasing with >=3 enumerated task ids must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'Queued tasks 1985, 1986, 1987 as a batch'
        assert is_batch_plan_framing(text) is True, (
            f'Expected is_batch_plan_framing to return True for a queued+batch '
            f'enumeration shape, got False.\ntext={text!r}'
        )

    # ------------------------------------------------------------------ #
    # is_batch_plan_framing — negative fixtures (must return False)
    # ------------------------------------------------------------------ #

    def test_negative_ordinary_single_task_fact(self):
        """An ordinary single-task fact (no range/enumeration) must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'Task 1985 implemented merge_gates.py'
        assert is_batch_plan_framing(text) is False, (
            f'Expected is_batch_plan_framing to return False for an ordinary '
            f'single-task fact, got True.\ntext={text!r}'
        )

    def test_negative_single_id_with_queue_word(self):
        """A single id with a queue word (no range, no >=3 enumeration) must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'Queued task 1985'
        assert is_batch_plan_framing(text) is False, (
            f'Expected is_batch_plan_framing to return False for a single queued '
            f'task id, got True.\ntext={text!r}'
        )

    def test_negative_count_snapshot_no_batch_marker(self):
        """A count-snapshot line with no batch/queue marker must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'project has 3 blocked, 18 done'
        assert is_batch_plan_framing(text) is False, (
            f'Expected is_batch_plan_framing to return False for a count-snapshot '
            f'line without a batch/queue marker, got True.\ntext={text!r}'
        )

    def test_negative_bare_number_range_no_batch_marker(self):
        """A bare number range with no batch/queue marker must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import is_batch_plan_framing

        text = 'covers years 2020-2026'
        assert is_batch_plan_framing(text) is False, (
            f'Expected is_batch_plan_framing to return False for a bare number '
            f'range without a batch/queue marker, got True.\ntext={text!r}'
        )


# ---------------------------------------------------------------------------
# extract_batch_plan_task_ids (task 2033)
# ---------------------------------------------------------------------------


class TestExtractBatchPlanTaskIds:
    """Tests for extract_batch_plan_task_ids() in recon_prose_grammar.py.

    Reuses TASK_ID_RANGE_RE / TASK_ID_TOKEN_RE — the same regexes
    is_batch_plan_framing uses — to turn batch-plan text into a concrete set
    of enumerated task ids. This powers the promotion-time gate (task 2033):
    a batch-plan episode is withheld from promotion while any enumerated
    sibling id is still active. Intended to be called only after
    is_batch_plan_framing(text) has already returned True for the same text.
    """

    def test_range_expands_to_full_inclusive_set(self):
        """A 'lo-hi' range expands to the full inclusive set of ids."""
        from fused_memory.reconciliation.recon_prose_grammar import extract_batch_plan_task_ids

        text = 'Merge-queue modularization batch queued as df 1985-2002'
        result = extract_batch_plan_task_ids(text)
        expected = set(range(1985, 2003))
        assert len(expected) == 18, 'sanity check on the fixture itself'
        assert result == expected, (
            f'Expected extract_batch_plan_task_ids to expand the range to the '
            f'full inclusive 18-id set, got {result!r}.\ntext={text!r}'
        )

    def test_to_form_range_expands_identically(self):
        """A 'lo to hi' range expands identically to the '-' form."""
        from fused_memory.reconciliation.recon_prose_grammar import extract_batch_plan_task_ids

        text = 'Queued tasks 1985 to 2002 as a batch'
        result = extract_batch_plan_task_ids(text)
        expected = set(range(1985, 2003))
        assert result == expected, (
            f'Expected extract_batch_plan_task_ids to expand the "to" form range '
            f'identically to the "-" form, got {result!r}.\ntext={text!r}'
        )

    def test_enumeration_of_ids_returns_exact_set(self):
        """An enumeration of >=3 individual task ids returns exactly those ids."""
        from fused_memory.reconciliation.recon_prose_grammar import extract_batch_plan_task_ids

        text = 'Queued tasks 1985, 1986, 1987 as a batch'
        result = extract_batch_plan_task_ids(text)
        assert result == {1985, 1986, 1987}, (
            f'Expected extract_batch_plan_task_ids to return exactly the '
            f'enumerated ids, got {result!r}.\ntext={text!r}'
        )

    def test_combined_range_and_standalone_token_returns_union(self):
        """A range plus an extra standalone token returns the union of both."""
        from fused_memory.reconciliation.recon_prose_grammar import extract_batch_plan_task_ids

        text = 'Batch queued as df 1985-1990, plus follow-up 2050'
        result = extract_batch_plan_task_ids(text)
        expected = set(range(1985, 1991)) | {2050}
        assert result == expected, (
            f'Expected extract_batch_plan_task_ids to return the union of the '
            f'range expansion and the standalone token, got {result!r}.\ntext={text!r}'
        )

    def test_pathological_wide_range_capped_to_endpoints(self):
        """A pathologically wide range returns only its two endpoints, not the full span."""
        from fused_memory.reconciliation.recon_prose_grammar import extract_batch_plan_task_ids

        text = 'Batch queued as df 10000000-99999999'
        result = extract_batch_plan_task_ids(text)
        assert result == {10000000, 99999999}, (
            f'Expected extract_batch_plan_task_ids to cap a pathologically wide '
            f'range to just its two endpoints (range-expansion cap guard) instead '
            f'of materializing the full span, got a set of size {len(result)}.'
            f'\ntext={text!r}'
        )


# ---------------------------------------------------------------------------
# Clause boundary grammar — WIDE_CLAUSE_BOUNDARY_RE (task 3403)
# ---------------------------------------------------------------------------


class TestClauseSplitRe:
    """Tests for WIDE_CLAUSE_BOUNDARY_RE in recon_prose_grammar.py — the clause boundary
    services/completion_claim_gate.py and scripts/audit_duplicate_memories.py split on.

    Task 3403. The original alphabet was a bare character class, ``[.;\\n!?]``,
    so EVERY dot was a clause boundary. Recon-authored prose is dense with
    dotted tokens — ``dark-factory-orchestrator.yaml``, ``CLAUDE.md:95``,
    ``.envrc``, ``v1.2.3``, ``1.5s``, dotted Python identifiers such as
    ``recon_prose_grammar.TASK_REF_RE`` — and every one of them shattered the sentence
    containing it. When the shatter landed BETWEEN a task reference and the
    status marker in its own sentence, clause-scoped association returned the
    EMPTY SET on real recon-authored content (probe memory
    80d3f4c9-c334-490e-ab14-443b8aebb5c1): both detectors were silently inert on
    exactly the corpus they were written for.

    The widened form guards the dot with a RIGHT-SIDE lookahead only —
    ``\\.(?!\\w)|[;\\n!?]``. Right-side-only is load-bearing: a left-side
    lookbehind, or a whitespace-on-both-sides rule, would stop splitting
    ``'done. Task'`` — and that split is the precision guarantee separating
    these detectors from is_mixed_temporal_framing (see
    test_negative_two_different_task_ids below).

    These tests pin both halves of the contract — the dotted tokens that must
    NOT split, and every terminator that must still split — so a later edit to
    the splitter can neither re-shatter technical prose nor quietly drop a
    terminator.
    """

    # ------------------------------------------------------------------ #
    # dotted technical tokens must NOT be clause boundaries (the defect)
    # ------------------------------------------------------------------ #

    def test_negative_dotted_tokens_are_not_clause_boundaries(self):
        """A dot followed by a word character belongs to a token, not to a
        sentence boundary: each of these real-corpus shapes must survive as a
        single, unsplit clause. Under the pre-3403 ``[.;\\n!?]`` alphabet every
        one of them was broken into two or more pieces.
        """
        from fused_memory.reconciliation.recon_prose_grammar import WIDE_CLAUSE_BOUNDARY_RE

        for text in (
            'dark-factory-orchestrator.yaml',
            'CLAUDE.md:95',
            '.envrc',
            'v1.2.3',
            '1.5s',
            'task_filter.TASK_REF_RE',
        ):
            assert WIDE_CLAUSE_BOUNDARY_RE.split(text) == [text], (
                f'Expected a dotted technical token to yield exactly one '
                f'non-empty clause, unsplit.\ntext={text!r}'
            )

    # ------------------------------------------------------------------ #
    # every pre-existing terminator must still split
    # ------------------------------------------------------------------ #

    def test_positive_sentence_terminators_still_split(self):
        """Narrowing the dot must cost no terminator: '.', ';', newline, '!' and
        '?' all still end a clause, including a trailing '.' at end-of-string.

        ``'a. b'`` is the case the right-side-only guard exists to preserve — a
        lookbehind-based narrowing would stop splitting it, which is what makes
        the two-different-ids precision tests pass.
        """
        from fused_memory.reconciliation.recon_prose_grammar import WIDE_CLAUSE_BOUNDARY_RE

        for text, expected in (
            ('a. b', ['a', ' b']),
            ('a.', ['a', '']),
            ('a;b', ['a', 'b']),
            ('a\nb', ['a', 'b']),
            ('a!b', ['a', 'b']),
            ('a?b', ['a', 'b']),
        ):
            assert WIDE_CLAUSE_BOUNDARY_RE.split(text) == expected, (
                f'Expected the clause splitter to still break on this sentence '
                f'terminator.\ntext={text!r}'
            )

    # ------------------------------------------------------------------ #
    # arity: the splitter must never capture
    # ------------------------------------------------------------------ #

    def test_clause_split_re_has_no_capture_group(self):
        """``re.split`` on a pattern carrying a capture group interleaves the
        matched separators into its result, so both callers' per-clause loops
        would start seeing bare '.'/';' fragments as clauses. The widened form
        uses a non-capturing lookahead precisely for this reason; the arity is
        pinned so a later edit cannot reintroduce a group.
        """
        from fused_memory.reconciliation.recon_prose_grammar import WIDE_CLAUSE_BOUNDARY_RE

        assert WIDE_CLAUSE_BOUNDARY_RE.groups == 0, (
            f'Expected WIDE_CLAUSE_BOUNDARY_RE to carry zero capture groups so '
            f're.split returns clauses only.\npattern={WIDE_CLAUSE_BOUNDARY_RE.pattern!r}'
        )

    # ------------------------------------------------------------------ #
    # consumer set: the safety case is a claim about WHO imports this
    # ------------------------------------------------------------------ #

    def test_clause_split_re_has_no_out_of_module_consumers(self):
        """WIDE_CLAUSE_BOUNDARY_RE is for ALLOWLISTED consumers only — scanned,
        not asserted in prose.

        Widening the splitter is only defensible because of who reads it: a
        longer clause must cost a consumer nothing that outlives the next
        cycle. The argument is restated in
        docs/recon-prose-grammar.md §"WIDE_CLAUSE_BOUNDARY_RE" — but a
        restatement is not an enforcement.

        That contract was already violated once, before anything checked it:
        the task 3403 review found services/completion_claim_gate.py importing
        this constant while its attribution still scaled with clause length —
        every ref in a clause inherited the clause's completion phrasing — so
        durably tagged episodes and operator escalations absorbed the
        widening's over-fire. Absent this test, the NEXT such importer would
        invalidate the safety case just as silently — every existing test would
        still pass, because they pin the splitter's alphabet and arity, not its
        blast radius.

        The scan is AST-based rather than textual on purpose: the name appears
        in prose all over this subsystem (comment blocks, docstrings,
        cross-references in audit_duplicate_memories), and only a CODE-level
        reference — an import, a Name, an attribute access — can actually
        propagate the widening. ast.walk sees none of the prose.

        A new importer must first show that fail-safe direction. If a longer clause on its path costs anything
        that does not self-heal next cycle — a retired edge, a durable tag, an
        escalation already in the human queue — it wants
        STRICT_CLAUSE_BOUNDARY_RE, and adding itself to the allowlist below is
        the wrong fix. The one exception is a corpus-tagging consumer whose
        attribution does not scale with clause length.

        services/completion_claim_gate.py (task 4853) is that exception. It
        binds each completion marker to its ONE nearest ref and never lets a
        binding cross a barrier (', ', 'and', 'while', ...), so a longer clause
        adds candidate refs without adding claims, and the widening buys back
        the recall the strict alphabet cost it ('Task 5252 (see CLAUDE.md:95)
        has landed').

        scripts/audit_duplicate_memories.py (task 3891) made that showing and
        is the second allowlist entry. Its
        `find_liveness_snapshot_recurrences` keys each subject of a
        point-in-time liveness snapshot on the clause(s) naming it, and that
        path is REPORT-ONLY: its groups never reach `delete_candidates`
        (enforced there by `test_no_liveness_member_is_ever_a_delete_candidate`
        and `test_the_apply_gate_is_never_handed_a_liveness_group`), and the
        report is rebuilt from scratch on every run. An over-long clause there
        merges two subjects' facts into one reported group — a reviewer's
        glance, gone next cycle, with nothing durable written. That fail-safe
        direction is also why
        STRICT_CLAUSE_BOUNDARY_RE would be the wrong constant for it: its
        narrower alphabet returned the EMPTY SET on all four of the real
        records that detector exists for.
        """
        import ast
        from pathlib import Path

        package_root = Path(__file__).resolve().parents[1]
        # Every file allowed to reference the widened constant in CODE.
        name = 'WIDE_CLAUSE_BOUNDARY_RE'
        allowlist = {
            'src/fused_memory/reconciliation/recon_prose_grammar.py',
            'scripts/audit_duplicate_memories.py',
            'src/fused_memory/services/completion_claim_gate.py',
        }
        skip_parts = {'.venv', 'site-packages', '__pycache__'}

        consumers: set[str] = set()
        scanned = 0
        for root in (package_root / 'src', package_root / 'scripts'):
            for path in sorted(root.rglob('*.py')):
                if skip_parts.intersection(path.parts):
                    continue
                scanned += 1
                tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
                for node in ast.walk(tree):
                    if (
                        (isinstance(node, ast.Name) and node.id == name)
                        or (isinstance(node, ast.Attribute) and node.attr == name)
                        or (
                            isinstance(node, ast.ImportFrom)
                            and any(alias.name == name for alias in node.names)
                        )
                    ):
                        consumers.add(path.relative_to(package_root).as_posix())
                        break

        assert scanned > 50, (
            f'Expected the scan to reach the package sources; only {scanned} files '
            f'were parsed, so a passing result would be vacuous.\nroot={package_root}'
        )
        assert consumers == allowlist, (
            f'WIDE_CLAUSE_BOUNDARY_RE gained an out-of-module consumer. The widening is '
            f'only safe for report-only callers whose cost is gone next cycle, or whose '
            f'attribution does not scale with clause length (completion_claim_gate '
            f'binds each marker to one nearest ref); if a longer clause on this '
            f'path retires an edge, writes a durable tag, or files an escalation, '
            f'import recon_prose_grammar.STRICT_CLAUSE_BOUNDARY_RE instead.'
            f'\nunexpected={sorted(consumers - allowlist)!r}'
            f'\nmissing={sorted(allowlist - consumers)!r}'
        )


# ---------------------------------------------------------------------------
# Task-reference grammar — TASK_REF_RE (task 3403)
# ---------------------------------------------------------------------------


class TestTaskRefRe:
    """Tests for TASK_REF_RE in recon_prose_grammar.py — the shared explicit
    task-reference grammar.

    Task 3403, second half. The separator between the anchor and the digits was
    ``\\s*#?\\s*``, which admits 'task 94', 'df 94', '#94', 'task #94' and
    'task # 94' but NOT 'task/94' — the orchestrator's own branch-name
    convention, the form that appears in every merge commit subject ('Merge
    task/3698 into main') and throughout recon prose about branches and
    worktrees. Adding '/' to that separator character class is what this
    widening does; the prior art is
    audit_found_on_main_provenance.py:98, which already spells the same
    reference form with the same trailing-\\b discipline.

    This regex is the most consequential in the module: two of its three
    out-of-module consumers end in memory_service.update_edge(invalid_at=...),
    a real Graphiti edge retirement. So the negative cases below matter as much
    as the positive ones — they are the net that keeps the anchoring honest.
    ``\\btask\\b`` (not ``task\\w*``) is what keeps 'get_task' and
    'task_knowledge_sync' from being read as references, and the trailing
    ``\\b`` on the digit group is what stops 'task/339' being read out of
    'task/3399'.
    """

    # ------------------------------------------------------------------ #
    # slash form — the new grammar (task 3403)
    # ------------------------------------------------------------------ #

    def test_positive_slash_form_references(self):
        """The 'task/<id>' branch-name form, and its df/spaced variants, must
        each resolve to the bare id. All MEASURED [] before the widening.
        """
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        for text in ('task/94', 'df/94', 'task / 94', 'Task/94'):
            assert TASK_REF_RE.findall(text) == ['94'], (
                f"Expected ['94'] for the slash-form task reference.\ntext={text!r}"
            )

    # ------------------------------------------------------------------ #
    # pre-existing forms must not regress
    # ------------------------------------------------------------------ #

    def test_positive_existing_forms_still_match(self):
        """Every reference form the grammar already admitted must survive the
        widening unchanged — the '/' is added to the existing separator, it does
        not replace anything.
        """
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        for text in ('task 94', 'df 94', '#94', 'task #94', 'task # 94'):
            assert TASK_REF_RE.findall(text) == ['94'], (
                f"Expected ['94'] for a pre-existing task-reference form."
                f'\ntext={text!r}'
            )

    # ------------------------------------------------------------------ #
    # word-boundary guard — the false positives that must stay excluded
    # ------------------------------------------------------------------ #

    def test_negative_word_boundary_guard_holds(self):
        """The anchor must stay ``\\btask\\b``/``\\bdf\\b``, never ``task\\w*`` and
        never a '/'-folded anchor.

        Each of these is a real shape from the corpus that must NOT read as a
        task reference: a tool name ('get_task'), a recon stage name
        ('task_knowledge_sync'), a worktree path whose segment is the PLURAL
        'tasks' (not ``\\btask\\b``), and a filesystem path that merely follows
        the word 'task'. All four MEASURED [] both before and after the
        widening; they are the regression net that keeps a future widening
        honest. The audit script's
        test_untasked_snapshot_is_counted_not_silently_dropped depends on the
        first two in particular.
        """
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        for text in (
            'get_task reports status="in-progress"',
            'task_knowledge_sync 12',
            '.worktrees/tasks/94/plan.json',
            'task /tmp/5 was written',
        ):
            assert TASK_REF_RE.findall(text) == [], (
                f'Expected [] — this must not read as an explicit task '
                f'reference.\ntext={text!r}'
            )

    # ------------------------------------------------------------------ #
    # foreign numbers — a PR/issue/GitHub '#N' is never a task id (task 4853)
    # ------------------------------------------------------------------ #

    @pytest.mark.parametrize(
        'text',
        [
            'Merged PR #4521 into main',
            'Merged PR#4521 into main',
            'pull request #4521',
            'merge request #4521',
            'the upstream issue #123',
            'issues #123',
            'GH #12',
            'MR #7',
            'see owner/repo#123',
            'dark_factory#2748',
            # Every cue-to-'#' gap in _FOREIGN_CUE_GAPS, not only one space.
            'PR  #4521 merged',
            'PR\t#4521 merged',
            'issue:#12 was closed as dup',
            'issue: #12 was closed as dup',
        ],
    )
    def test_negative_foreign_number_cues_are_not_task_refs(self, text):
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        assert TASK_REF_RE.findall(text) == [], (
            f'Expected [] — a cue-preceded or word-attached #N names a PR, an '
            f'issue or another repository, not a task.\ntext={text!r}'
        )

    @pytest.mark.parametrize(
        ('text', 'refs'),
        [('PR   #4521 merged', ['4521']), ('PRs #1 and #2', ['2'])],
    )
    def test_wider_gaps_and_coordinated_lists_are_accepted_residuals(self, text, refs):
        """Pinned so the residuals named at TASK_REF_RE stay visible: a gap
        wider than _FOREIGN_CUE_GAPS spells out, and every number after the
        first in a coordinated list, still read as task refs."""
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        assert TASK_REF_RE.findall(text) == refs

    @pytest.mark.parametrize(
        'text',
        ['#94', '(#94)', 'see #94 for details', 'task #94', 'df #94', 'blocked on #94'],
    )
    def test_positive_bare_hash_refs_still_match(self, text):
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        assert TASK_REF_RE.findall(text) == ['94'], (
            f"Expected ['94'] — a bare '#N' is still a task reference.\ntext={text!r}"
        )

    # ------------------------------------------------------------------ #
    # arity: exactly one capture group
    # ------------------------------------------------------------------ #

    def test_task_ref_re_has_exactly_one_capture_group(self):
        """The id must be the pattern's ONLY group.

        Load-bearing: consumers call ``int(m)`` over
        ``TASK_REF_RE.findall(clause)`` — a second group makes findall return
        tuples and that raises — and
        stale_priority_override_edge_sweep.extract_priority_override_task_id
        reads ``.group(1)``. This is why the slash form is added as a character
        class in the existing separator (``\\s*[#/]?\\s*``) rather than as a new
        alternation arm.
        """
        from fused_memory.reconciliation.recon_prose_grammar import TASK_REF_RE

        assert TASK_REF_RE.groups == 1, (
            f'Expected TASK_REF_RE to carry exactly one capture group (the id), '
            f'so findall returns plain strings.\npattern={TASK_REF_RE.pattern!r}'
        )


class TestLiveTaskStatusFraming:
    """Tests for frames_live_task_status_as_current_fact() in recon_prose_grammar.py.

    Detects text that frames a point-in-time snapshot of LIVE
    task-table fields (status=, claimant_run_id=, heartbeat_at=, pid=) — or a
    clear paraphrase ("is actively driven by", "confirmed LIVE/in-progress")
    — as a STANDING/current fact rather than a timestamped point-in-time
    check (Stage-1 reify finding 82c8a42a; 2026-07-14 instances task 5207 /
    Graphiti episode 2df7dda7 and task 5208 / mem0 memory bc2126d4).

    Exempts the durable form the task prescribes: "a liveness/status check
    was performed/reported ... at <timestamp>" or "as of <timestamp> ...
    reported" — content already framed as a point-in-time check must NOT
    fire even though it necessarily still mentions the live field/value.
    """

    # ------------------------------------------------------------------ #
    # positive fixtures (current-fact framing -> True)
    # ------------------------------------------------------------------ #

    def test_positive_bare_field_token_framing(self):
        """Bare live-field-token snapshot (status=/claimant_run_id=/heartbeat_at=)
        framed with no point-in-time-check anchor must fire.
        """
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = (
            'task 5207 status=in-progress, claimant_run_id=run/session/pid=1234, '
            'heartbeat_at=2026-07-14T20:31:00Z'
        )
        assert frames_live_task_status_as_current_fact(text) is True, (
            f'Expected True for bare live-field-token framing.\ntext={text!r}'
        )

    def test_positive_pid_only_snapshot(self):
        """A pid=-only snapshot (no other live-field token) must still fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = 'task 5209 pid=48213 on worker-node-3'
        assert frames_live_task_status_as_current_fact(text) is True, (
            f'Expected True for a pid=-only snapshot.\ntext={text!r}'
        )

    def test_positive_actively_driven_by_paraphrase(self):
        """The 'is actively driven by' paraphrase must fire without any bare
        field token present.
        """
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = 'task 5208 is actively driven by run abc123'
        assert frames_live_task_status_as_current_fact(text) is True, (
            f"Expected True for 'is actively driven by' paraphrase.\ntext={text!r}"
        )

    def test_positive_confirmed_live_paraphrase(self):
        """The 'confirmed LIVE / in-progress' paraphrase must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = 'task 5208 confirmed LIVE / in-progress'
        assert frames_live_task_status_as_current_fact(text) is True, (
            f"Expected True for 'confirmed LIVE / in-progress' paraphrase.\ntext={text!r}"
        )

    # ------------------------------------------------------------------ #
    # negative/exemption fixtures (must return False)
    # ------------------------------------------------------------------ #

    def test_negative_durable_point_in_time_check_form(self):
        """The canonical durable form ('a liveness check performed at
        <timestamp> reported ...') contains status= but is a timestamped
        point-in-time check -> must NOT fire. Proves the guard rewards the
        correct form instead of blocking it.
        """
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = (
            'A liveness check performed at 2026-07-14T20:31:00Z reported task '
            '5207 status=in-progress.'
        )
        assert frames_live_task_status_as_current_fact(text) is False, (
            f'Expected False for the durable timestamped point-in-time-check '
            f'form.\ntext={text!r}'
        )

    def test_negative_as_of_durable_form(self):
        """The 'as of <timestamp>, status=...' durable shape must NOT fire.

        Uses a fixture that trips LIVE_TASK_STATUS_RE (status=) so this test
        genuinely exercises the 'as of' branch of POINT_IN_TIME_CHECK_RE,
        rather than passing merely because the outer live-status marker
        never matched in the first place.
        """
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = 'as of 2026-07-14T20:31Z, task 5208 status=claimed'
        assert frames_live_task_status_as_current_fact(text) is False, (
            f"Expected False for the 'as of <timestamp>, status=...' durable "
            f'form.\ntext={text!r}'
        )

    def test_positive_vague_as_of_without_timestamp_still_fires(self):
        """A vague 'as of' with no attached date/timestamp token must NOT be
        exempted -- only a genuine timestamped point-in-time check should be.

        Guards against the exemption being trivially bypassable by the bare
        words "as of" with no real timestamp following (e.g. "as of the
        latest run"), which would let exactly the current-fact framing this
        detector targets slip through unblocked.
        """
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = (
            'As of the latest run, task 5207 status=in-progress and '
            'actively driven by run abc123'
        )
        assert frames_live_task_status_as_current_fact(text) is True, (
            f"Expected True: a vague 'as of' with no timestamp token must "
            f'not exempt current-fact framing.\ntext={text!r}'
        )

    def test_negative_no_live_status_marker(self):
        """Content with no live-status marker at all must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        text = 'Task 5207 was implemented via a new regex guard.'
        assert frames_live_task_status_as_current_fact(text) is False, (
            f'Expected False when no live-status marker is present.\ntext={text!r}'
        )

    def test_negative_empty_string(self):
        """Empty string must NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            frames_live_task_status_as_current_fact,
        )

        assert frames_live_task_status_as_current_fact('') is False, (
            'Expected False for empty string.'
        )


# ---------------------------------------------------------------------------
# is_proposed_resolution_framing (task 2447)
# ---------------------------------------------------------------------------


class TestIsProposedResolutionFraming:
    """Tests for is_proposed_resolution_framing() in recon_prose_grammar.py.

    Detects proposed/conditional resolution-option prose in a task
    description — a structurally-specific anchor phrase ("resolution
    option(s)", "architect('s) call", "proposed fix/resolution/approach/
    change/option", "candidate fix(es)", "not-yet-implemented") — the
    ingest-time signal used to auto-upgrade temporal_context to 'planning'
    so an aspirational/unchosen option never gets extracted as unqualified
    current-state fact (incident: episode 7882dcdc, task 2444's RESOLUTION
    OPTIONS section produced the contradicting edge "entry.verify_task is
    awaited before the registry transition to FINALIZING occurs").

    Deliberately does NOT fire on bare modal verbs (should/would/could/
    propose) in isolation — those are ubiquitous in legitimate current-state
    facts and would massively over-fire; see the negative fixtures below.
    """

    # ------------------------------------------------------------------ #
    # positive fixtures (proposed-resolution framing -> True)
    # ------------------------------------------------------------------ #

    def test_positive_incident_resolution_options_architect_call(self):
        """The real incident text (task 2444's RESOLUTION OPTIONS section) must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = (
            'RESOLUTION OPTIONS (architect call — pick one, land as a RED/GREEN pair):\n'
            '(a) Move the VERIFYING->FINALIZING _note_transition to AFTER '
            '`await entry.verify_task` ...'
        )
        assert is_proposed_resolution_framing(text) is True, (
            f'Expected is_proposed_resolution_framing to return True for the incident '
            f'RESOLUTION OPTIONS / architect call shape, got False.\ntext={text!r}'
        )

    def test_positive_proposed_fix_phrase(self):
        """A 'Proposed fix: ...' phrasing must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = 'Proposed fix: move the transition after the await.'
        assert is_proposed_resolution_framing(text) is True, (
            f'Expected is_proposed_resolution_framing to return True for a '
            f"'Proposed fix:' shape, got False.\ntext={text!r}"
        )

    def test_positive_architects_call_candidate_fixes(self):
        """An \"architect's call\" + \"candidate fixes\" shape must fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = "architect's call — pick one of the candidate fixes below"
        assert is_proposed_resolution_framing(text) is True, (
            f"Expected is_proposed_resolution_framing to return True for an "
            f"architect's-call + candidate-fixes shape, got False.\ntext={text!r}"
        )

    def test_positive_architects_call_unicode_apostrophe(self):
        """amendment (reviewer_comprehensive): the Unicode right single quote
        (U+2019) possessive form "architect’s call" must fire, not just the
        ASCII straight-apostrophe spelling — LLM-generated prose commonly emits
        the curly quote."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = 'architect’s call — pick one of the options below'
        assert is_proposed_resolution_framing(text) is True, (
            f'Expected is_proposed_resolution_framing to return True for a '
            f"Unicode-apostrophe 'architect’s call' shape, got False.\ntext={text!r}"
        )

    # ------------------------------------------------------------------ #
    # negative fixtures (precision guards — must return False)
    # ------------------------------------------------------------------ #

    def test_negative_bare_modal_should(self):
        """An ordinary current-state fact using a bare modal verb ('should') must
        NOT fire — proves bare 'should' alone does not trigger the detector."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = 'The FINALIZING transition should fire after entry.verify_task resolves'
        assert is_proposed_resolution_framing(text) is False, (
            f'Expected is_proposed_resolution_framing to return False for a bare '
            f'modal-verb current-state fact, got True.\ntext={text!r}'
        )

    def test_negative_extracted_edge_wording(self):
        """The extracted-edge text itself, as a standalone assertion, must NOT fire —
        proves the guard keys off source (task-description) framing, not edge wording."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = (
            'InflightEntry.phase transitions to FINALIZING after entry.verify_task '
            'is completed'
        )
        assert is_proposed_resolution_framing(text) is False, (
            f'Expected is_proposed_resolution_framing to return False for the '
            f'extracted-edge wording, got True.\ntext={text!r}'
        )

    def test_negative_batch_plan_independent(self):
        """A batch-plan line must NOT fire — proves independence from is_batch_plan_framing."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = 'Merge-queue batch queued together as df 1985-2002'
        assert is_proposed_resolution_framing(text) is False, (
            f'Expected is_proposed_resolution_framing to return False for a '
            f'batch-plan line, got True.\ntext={text!r}'
        )

    def test_negative_resolved_and_option_apart(self):
        """'resolved' and 'option' appearing apart (not as the anchor phrase) must
        NOT fire."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        text = 'We resolved the merge conflict and shipped the chosen option'
        assert is_proposed_resolution_framing(text) is False, (
            f'Expected is_proposed_resolution_framing to return False when '
            f"'resolved'/'option' appear apart, got True.\ntext={text!r}"
        )

    def test_negative_bare_resolution_options_no_structural_cue(self):
        """amendment (reviewer_comprehensive precision finding): a bare
        'resolution options' substring with no nearby 'architect call' / 'pick
        one' structural cue must NOT fire — proves the anchor requires the
        co-occurrence, not just the standalone substring, since add_episode
        applies this detector to all ingested content, not only task
        descriptions."""
        from fused_memory.reconciliation.recon_prose_grammar import (
            is_proposed_resolution_framing,
        )

        for text in (
            'We evaluated the display resolution options and picked 1920x1080.',
            'The merge-conflict resolution options were reviewed in standup.',
        ):
            assert is_proposed_resolution_framing(text) is False, (
                f'Expected is_proposed_resolution_framing to return False for a bare '
                f"'resolution options' substring with no structural cue, got True."
                f'\ntext={text!r}'
            )


# ---------------------------------------------------------------------------
# Module boundary — the grammar and the task-tree renderer never import each other
# ---------------------------------------------------------------------------

_GRAMMAR_MODULE = 'fused_memory.reconciliation.recon_prose_grammar'
_TASK_TREE_MODULE = 'fused_memory.reconciliation.task_filter'

_IMPORT_CLOSURE_PROBE = '''
import importlib, json, sys
for name in sys.argv[1:]:
    importlib.import_module(name)
print(json.dumps(sorted(m for m in sys.modules if m.startswith('fused_memory'))))
'''

_IMPORT_PROBE_BUDGET_S = 120.0


def _fresh_import_closure(module: str) -> set[str]:
    """Every ``fused_memory`` module loaded by importing *module* in a fresh interpreter."""
    probe = run_on_own_time(
        [sys.executable, '-c', _IMPORT_CLOSURE_PROBE, module], budget=_IMPORT_PROBE_BUDGET_S,
    )
    assert probe.returncode == 0, probe.stderr
    return set(json.loads(probe.stdout.splitlines()[-1]))


class TestModuleBoundary:
    """PRD D5: the recon prose grammar and the task-tree renderer are two
    modules, and neither imports the other — no shim stitches the halves.

    Each import runs in a fresh interpreter, so a module an earlier test
    already imported cannot hide a dependency.
    """

    def test_grammar_import_does_not_load_the_task_tree_renderer(self):
        loaded = _fresh_import_closure(_GRAMMAR_MODULE)

        assert _GRAMMAR_MODULE in loaded, sorted(loaded)
        assert _TASK_TREE_MODULE not in loaded, (
            f'Importing {_GRAMMAR_MODULE} loaded {_TASK_TREE_MODULE}. D5: the '
            f'recon prose grammar imports nothing from the task-tree renderer.'
            f'\nloaded={sorted(loaded)!r}'
        )

    def test_task_tree_import_does_not_load_the_grammar(self):
        loaded = _fresh_import_closure(_TASK_TREE_MODULE)

        assert _TASK_TREE_MODULE in loaded, sorted(loaded)
        assert _GRAMMAR_MODULE not in loaded, (
            f'Importing {_TASK_TREE_MODULE} loaded {_GRAMMAR_MODULE}. D5: the '
            f'task-tree renderer imports nothing from the recon prose grammar, '
            f'and re-exports none of its names.'
            f'\nloaded={sorted(loaded)!r}'
        )
