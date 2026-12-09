"""Tests for the already-tracked systemic-pattern filter in fused_memory.reconciliation.flag_filters.systemic_pattern."""
from __future__ import annotations

import logging
from unittest.mock import AsyncMock

import pytest

from fused_memory.reconciliation.flag_identity import FamilyMatch


# ---------------------------------------------------------------------------
# filter_already_tracked_systemic_patterns pure-helper tests (task 2416, step-1)
def _make_never_tracked_flag() -> dict:
    """A systemic_pattern finding asserting an idea was never tracked.

    Module-level (task 4381 amendment): this factory had been copy-pasted
    identically into every class that needed it.
    """
    return {
        'task_id': None,
        'category': 'systemic_pattern',
        'flag_type': 'systemic_pattern',
        'description': (
            'This systemic pattern was never converted to a tracked task: diff '
            'the project_status_correction cache against live get_statuses every '
            'cycle to catch drift.'
        ),
        'suggested_action': (
            'File a task to diff the cache against live status each cycle.'
        ),
    }


def _covering_task(*, task_id: str, status: str) -> dict:
    """A task whose title and description cover :func:`_make_never_tracked_flag`'s terms."""
    return {
        'id': task_id,
        'status': status,
        'title': (
            'Diff project_status_correction cache against live get_statuses '
            'every cycle'
        ),
        'description': (
            'Implemented a periodic diff of the cached project_status_correction '
            'value against a live get_statuses call each cycle to catch drift and '
            'correct stale cache entries before they propagate.'
        ),
    }


# ---------------------------------------------------------------------------
# filter_already_tracked_systemic_patterns core-drop test (task 2416, step-3)
# ---------------------------------------------------------------------------


class TestFilterAlreadyTrackedSystemicPatterns:
    """Tests for async filter_already_tracked_systemic_patterns(taskmaster,
    known_projects, flags) -> list[dict] (task 2416; second parameter widened
    from a single dark_factory_root to the cross-project map by task 4381).

    Drops a systemic_pattern 'never tracked' finding when a tracked
    task's title+description already covers its distinctive key terms —
    hardening against the e61b38f9/1938 false-positive incident (a finding
    claiming the 'diff project_status_correction cache vs live get_statuses
    every cycle' idea was never tracked, despite dark_factory task 1938
    (done, merged 2026-07-01) already implementing it).

    RED until step-4 adds filter_already_tracked_systemic_patterns to
    flag_filters/systemic_pattern.py.
    """

    @pytest.mark.asyncio
    async def test_drop_when_done_task_already_implements_the_idea(self):
        """Core e61b38f9/1938 scenario: DROP when a done task covers the idea."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [_covering_task(task_id='1938', status='done')],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [], (
            'systemic_pattern never-tracked finding must be DROPPED when done '
            f'dark_factory task 1938 already covers the idea; got {result!r}'
        )

    # ---- scope / keep-guard edge cases (step-5) ----------------------------

    @pytest.mark.asyncio
    async def test_keep_when_no_done_task_covers_the_idea(self):
        """(KEEP) No done task's terms cover the finding — real signal preserved."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [
                {
                    'id': '77',
                    'status': 'done',
                    'title': 'Rewrite the onboarding email template',
                    'description': (
                        'Refreshed wording and branding in the welcome email flow.'
                    ),
                },
            ],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            'Finding must be KEPT when no done task covers its key terms (real '
            f'systemic signal must be preserved); got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_non_systemic_pattern_flag_is_kept_and_get_tasks_not_called(self):
        """(KEEP, scope guard) Non-systemic_pattern flag_type is out of scope.

        get_tasks must NOT be called — the candidate list is empty before any
        taskmaster I/O is attempted.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = {
            'task_id': '42',
            'category': 'stale_metadata',
            'flag_type': 'stale_metadata',
            'description': 'This idea was never converted to a tracked task.',
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'Non-systemic_pattern flag must pass through unchanged; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_systemic_pattern_without_never_tracked_language_is_kept_and_get_tasks_not_called(
        self,
    ):
        """(KEEP, scope guard) systemic_pattern flag lacking never-tracked language.

        get_tasks must NOT be called — the candidate list is empty before any
        taskmaster I/O is attempted.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': (
                'Recurring pattern: agents keep re-deriving the same cache diff '
                'each cycle.'
            ),
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'systemic_pattern flag without never-tracked language must be kept; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_candidate_with_too_few_key_terms_is_kept(self):
        """(KEEP) Fewer than min_key_terms distinctive terms — cannot match confidently.

        Even though a done task's text would otherwise fully cover this
        candidate's (tiny) term set, too few distinctive terms means the match
        cannot be trusted, so the finding must survive.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': 'This was never tracked: fix the cache.',
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [
                {
                    'id': '1',
                    'status': 'done',
                    'title': 'fix the cache',
                    'description': 'fix the cache',
                },
            ],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            'A candidate with fewer than min_key_terms distinctive terms must be '
            f'KEPT (cannot match confidently); got {result!r}'
        )

    # ---- status-policy + fail-open edge cases (step-7) ---------------------

    @pytest.mark.asyncio
    async def test_get_tasks_called_once_per_project_with_non_cancelled_statuses(self):
        """(a) get_tasks must be called once per project, not with the done-only pin.

        Task 2416 originally pinned ``statuses=['done']`` so a PENDING
        duplicate (like task 2412 in the e61b38f9 incident) could not suppress
        the finding that motivated filing it.  Task 4381 SUPERSEDES that under
        Leo's 2026-08-17 ruling (esc-3841-1): a merely-FILED task now
        suppresses, because the finding's complaint is that no task was filed.
        Only ``cancelled`` stays excluded.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        # The vocabulary is pinned LITERALLY, not against the production
        # constant (task 4381 amendment): comparing the call against the
        # constant it was built from proves only "the same object was
        # forwarded", so a regression of that constant back to ['done'] — the
        # very pin this task exists to supersede — would keep the test green.
        expected_statuses = sorted([
            'pending', 'in-progress', 'blocked', 'deferred', 'review',
            'merge-deferred', 'infra-hold', 'done',
        ])
        taskmaster.get_tasks.assert_called_once_with(
            '/df', statuses=expected_statuses,
        )

    @pytest.mark.asyncio
    async def test_none_taskmaster_keeps_all_flags(self):
        """(b) taskmaster is None → no-op KEEP-all (degrade to pass-through)."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()

        result = await filter_already_tracked_systemic_patterns(
            None, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'A None taskmaster must degrade to a no-op KEEP-all; got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_none_known_projects_keeps_all_flags_and_get_tasks_not_called(self):
        """(c) known_projects is None → no-op KEEP-all, get_tasks NOT called."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, None, [flag],
        )

        assert result == [flag], (
            f'A None known_projects must degrade to a no-op KEEP-all; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_empty_known_projects_keeps_all_flags_and_get_tasks_not_called(self):
        """(c) known_projects is {} → no-op KEEP-all, get_tasks NOT called."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {}, [flag],
        )

        assert result == [flag], (
            f'An empty known_projects must degrade to a no-op KEEP-all; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_tasks_raising_keeps_all_flags(self):
        """(d) get_tasks raising → fail-open KEEP-all."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(side_effect=RuntimeError('backend down'))

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'get_tasks raising must fail-open to KEEP-all; got {result!r}'
        )

    # ---- malformed get_tasks result edge cases (amendment pass) ------------

    @pytest.mark.asyncio
    async def test_get_tasks_returning_bare_list_keeps_all_flags(self):
        """A non-dict result (e.g. a bare list) degrades to zero done tasks."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value=[])

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'A non-dict get_tasks result must degrade to zero done tasks (KEEP-all); got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_get_tasks_result_missing_tasks_key_keeps_all_flags(self):
        """A dict result without a 'tasks' key degrades to zero done tasks."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f"A result missing 'tasks' must degrade to zero done tasks (KEEP-all); got {result!r}"
        )

    @pytest.mark.asyncio
    async def test_get_tasks_result_with_none_tasks_keeps_all_flags(self):
        """A result of {'tasks': None} degrades to zero done tasks."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': None})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f"A result of {{'tasks': None}} must degrade to zero done tasks (KEEP-all); got {result!r}"
        )

    # ---- match-coverage boundary + order preservation (amendment pass) ----

    @pytest.mark.asyncio
    async def test_coverage_exactly_at_threshold_drops(self):
        """A done task covering EXACTLY match_coverage (0.75) of a 4-term finding drops it.

        finding key terms: {widget, gizmo, gadget, doohickey} (4 terms — right at
        min_key_terms).  The done task's title+description covers 3 of the 4
        (widget, gizmo, gadget), i.e. coverage == 0.75 exactly — this must DROP
        under `>=`; an `>` regression would wrongly KEEP it.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': (
                'This idea was never converted to a tracked task: widget gizmo '
                'gadget doohickey.'
            ),
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [
                {
                    'id': '501',
                    'status': 'done',
                    'title': 'Add widget gizmo gadget support',
                    'description': (
                        'Implemented support for widget gizmo and gadget in the '
                        'module.'
                    ),
                },
            ],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [], (
            f'A done task covering exactly the 0.75 threshold must DROP; got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_coverage_just_below_threshold_keeps(self):
        """A done task covering only 2 of 4 finding terms (0.5 < 0.75) keeps it."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': (
                'This idea was never converted to a tracked task: widget gizmo '
                'gadget doohickey.'
            ),
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [
                {
                    'id': '502',
                    'status': 'done',
                    'title': 'Add widget gizmo support',
                    'description': (
                        'Implemented support for widget and gizmo in the module.'
                    ),
                },
            ],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            f'A done task covering only 0.5 of the finding terms (below 0.75) must KEEP; got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_verbose_unrelated_done_task_does_not_drop_real_finding(self):
        """A large, unrelated done task that coincidentally covers a finding's
        terms must NOT drop it — the task's own term set is dominated by
        unrelated content, so its match precision is far below the
        min_task_term_precision floor even though its coverage of the
        finding hits 1.0 (reviewer_comprehensive: coverage alone is not
        enough to trust a match).
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [
                {
                    'id': '999',
                    'status': 'done',
                    'title': 'Overhaul the onboarding wizard visual design system',
                    'description': (
                        'Redesigned button colors layout headers footers icons '
                        'animations tooltips modals dialogs banners forms fields '
                        'validators placeholders labels dropdowns checkboxes '
                        'radios sliders toggles avatars badges chips cards '
                        'panels tabs accordions carousels breadcrumbs paginators '
                        'steppers loaders spinners skeletons toasts snackbars '
                        'notifications alerts confirmations wizards onboarding '
                        'flows screens views pages routes navigation menus '
                        'sidebars themes palettes typography spacing margins '
                        'paddings borders shadows gradients transitions '
                        'animations incidentally also touched some diff project '
                        'status correction cache against live get_statuses cycle '
                        'catch drift related code paths while sweeping the whole '
                        'repository for stray references.'
                    ),
                },
            ],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            'A verbose, unrelated done task must not suppress a real systemic '
            f'signal just because it coincidentally covers its terms; got {result!r}'
        )

    @pytest.mark.asyncio
    async def test_order_preserved_with_multiple_candidates_and_benign_flags(self):
        """Surviving flag order is preserved with 2+ interleaved candidates.

        Layout: [benign1, candidateA(dropped), benign2, candidateB(kept), benign3].
        Only candidateA is covered by the one done task returned, so the
        expected survivors are [benign1, benign2, candidateB, benign3] in
        their original relative order.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        benign1 = {'task_id': '1', 'category': 'stale_metadata', 'flag_type': 'stale_metadata',
                   'description': 'Unrelated benign flag one.'}
        benign2 = {'task_id': '2', 'category': 'stale_metadata', 'flag_type': 'stale_metadata',
                   'description': 'Unrelated benign flag two.'}
        benign3 = {'task_id': '3', 'category': 'stale_metadata', 'flag_type': 'stale_metadata',
                   'description': 'Unrelated benign flag three.'}
        candidate_a = _make_never_tracked_flag()
        candidate_b = {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': (
                'This idea was never tracked: revamp the onboarding welcome '
                'banner email template design.'
            ),
        }

        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [_covering_task(task_id='1938', status='done')],
        })

        flags = [benign1, candidate_a, benign2, candidate_b, benign3]
        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, flags,
        )

        assert result == [benign1, benign2, candidate_b, benign3], (
            f'Surviving flags must preserve original relative order; got {result!r}'
        )


# ---------------------------------------------------------------------------
# ---- task 4381 step-13 ----
# RED: filter_already_tracked_systemic_patterns must span ALL known_projects
# and stop being done-only (Leo's 2026-08-17 ruling, esc-3841-1).
# ---------------------------------------------------------------------------


class TestSystemicPatternFamily:
    """The flag_type half of the systemic candidate test is SYSTEMIC_PATTERN_FAMILY."""

    @staticmethod
    def _covering_taskmaster() -> AsyncMock:
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [_covering_task(task_id='1938', status='done')],
        })
        return taskmaster

    @staticmethod
    def _flag(*, flag_type: str, category: str | None = None) -> dict:
        flag = _make_never_tracked_flag()
        del flag['category']
        flag['flag_type'] = flag_type
        if category is not None:
            flag['category'] = category
        return flag

    def test_the_systemic_pattern_vocabulary_is_a_canonical_family(self):
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            SYSTEMIC_PATTERN_FAMILY,
        )

        assert SYSTEMIC_PATTERN_FAMILY.match is FamilyMatch.CANONICAL
        assert SYSTEMIC_PATTERN_FAMILY.spellings == {'systemic_pattern'}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'respelled', ['Systemic-Pattern', 'pattern_systemic', 'SYSTEMIC PATTERN'],
    )
    async def test_a_respelled_systemic_pattern_flag_is_a_member(self, respelled):
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        result = await filter_already_tracked_systemic_patterns(
            self._covering_taskmaster(), {'dark_factory': '/df'},
            [self._flag(flag_type=respelled)],
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_possible_drift_log_names_the_family_and_the_outside_spelling(self, caplog):
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        taskmaster = self._covering_taskmaster()
        flag = self._flag(flag_type='systemic_pattern_recurrence')

        with caplog.at_level(logging.INFO, logger='fused_memory.reconciliation.flag_identity'):
            result = await filter_already_tracked_systemic_patterns(
                taskmaster, {'dark_factory': '/df'}, [flag],
            )

        drift = [
            r.getMessage()
            for r in caplog.records
            if 'systemic_pattern_filter_possible_drift' in r.getMessage()
        ]
        assert len(drift) == 1, drift
        assert drift[0].startswith('reconciliation.systemic_pattern_filter_possible_drift ')
        assert 'family=systemic_pattern' in drift[0]
        assert "unmatched_flag_types=['systemic_pattern_recurrence']" in drift[0]
        assert result == [flag]
        taskmaster.get_tasks.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_category_half_still_makes_a_candidate(self):
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = self._flag(flag_type='unrelated_finding', category='systemic_pattern')

        result = await filter_already_tracked_systemic_patterns(
            self._covering_taskmaster(), {'dark_factory': '/df'}, [flag],
        )

        assert result == []


class TestFilterAlreadyTrackedSystemicPatternsCrossProject:
    """Tests for filter_already_tracked_systemic_patterns(taskmaster,
    known_projects, flags) -> list[dict] (task 4381, GAP 2).

    Two behavioural changes land together here:

    1. **Cross-project.** The second parameter becomes the harness'
       ``known_projects`` map (matching filter_false_phantom_task_creation_flags'
       shape) instead of a single resolved ``dark_factory_root``, and the
       filter fans one ``get_tasks`` out per known project.  ALL projects are
       queried (unlike dedup_flags' foreign-only rule) because this filter
       matches on TEXT coverage, where a same-project match is genuine
       evidence -- the original 1938/2412 incident was entirely
       intra-dark_factory.
    2. **Not done-only.** ``statuses=['done']`` is superseded by
       ``NON_CANCELLED_TASK_STATUSES``: under the ruling a FILED-but-not-yet-
       landed task (pending/blocked/...) now DOES suppress, because the
       finding's own complaint is that no task was filed.  A cancelled task
       must still never suppress, or the complaint is silenced forever.

    RED until step-14 rewrites the filter and migrates every call site.
    """

    # ---- (a) status policy -------------------------------------------------

    @pytest.mark.asyncio
    async def test_get_tasks_requests_all_non_cancelled_statuses(self):
        """(a) The done-only pin is gone: every call requests NON_CANCELLED_TASK_STATUSES."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        # LITERAL vocabulary pin (task 4381 amendment) — asserting against the
        # production constant would survive a regression of that constant back
        # to the superseded ['done'].
        expected_statuses = sorted([
            'pending', 'in-progress', 'blocked', 'deferred', 'review',
            'merge-deferred', 'infra-hold', 'done',
        ])
        calls = taskmaster.get_tasks.call_args_list
        assert calls, 'get_tasks must be called for a registered project'
        for call in calls:
            statuses = call.kwargs.get('statuses')
            assert statuses == expected_statuses, (
                'get_tasks must request every non-cancelled status (the done-only '
                f'pin is superseded by task 4381); got {statuses!r}'
            )

    # ---- (b) pending task suppresses --------------------------------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('task_id', 'status'), [('3839', 'pending'), ('3833', 'blocked')],
    )
    async def test_filed_but_unfinished_task_drops_the_flag(self, task_id, status):
        """(b) The ruled widening: a merely-FILED covering task DROPS the finding.

        dark_factory 3833/3839 were blocked/pending, which is exactly why the
        observed flag survived the done-only filter.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [_covering_task(task_id=task_id, status=status)],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [], (
            f'A {status.upper()} covering task must DROP the never-tracked finding '
            f'under the "filed and not cancelled" policy; got {result!r}'
        )

    # ---- (c) foreign-project coverage --------------------------------------

    @pytest.mark.asyncio
    async def test_covering_task_only_in_foreign_project_drops_the_flag(self):
        """(c) The dark_factory pin is gone: a covering task in know_live also drops."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()

        def _by_root(root, **kwargs):
            if root == '/kl':
                return {'tasks': [_covering_task(task_id='598', status='pending')]}
            return {'tasks': []}

        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(side_effect=_by_root)

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df', 'know_live': '/kl'}, [flag],
        )

        assert result == [], (
            'A covering task living ONLY in a foreign known project must DROP the '
            f'finding (the dark_factory pin is gone); got {result!r}'
        )

    # ---- (d) belt-and-braces cancelled skip --------------------------------

    @pytest.mark.asyncio
    async def test_cancelled_task_returned_by_backend_does_not_drop_the_flag(self):
        """(d) A backend that ignores the statuses kwarg still cannot suppress.

        Asserted directly rather than left implied by the kwarg: a cancelled
        task must never silence the complaint, so the filter skips it
        client-side too.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [_covering_task(task_id='3839', status='cancelled')],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df'}, [flag],
        )

        assert result == [flag], (
            'A CANCELLED covering task must NOT drop the finding even when the '
            'backend ignores the statuses kwarg (client-side skip); '
            f'got {result!r}'
        )

    # ---- (e) fan-out -------------------------------------------------------

    @pytest.mark.asyncio
    async def test_fans_out_one_get_tasks_per_known_project(self):
        """(e) One get_tasks per known project, one call each."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df', 'know_live': '/kl'}, [flag],
        )

        assert taskmaster.get_tasks.call_count == 2, (
            'One get_tasks per known project is expected; got '
            f'{taskmaster.get_tasks.call_count}'
        )
        roots = {call.args[0] for call in taskmaster.get_tasks.call_args_list}
        assert roots == {'/df', '/kl'}, (
            f'Both project roots must be queried (order-independent); got {roots!r}'
        )

    # ---- (f) per-project fail-open ----------------------------------------

    @pytest.mark.asyncio
    async def test_one_project_erroring_does_not_blind_the_others(self):
        """(f) A raising project is logged and skipped; the healthy one still drops."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()

        def _by_root(root, **kwargs):
            if root == '/kl':
                raise RuntimeError('know_live backend down')
            return {'tasks': [_covering_task(task_id='3839', status='pending')]}

        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(side_effect=_by_root)

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df', 'know_live': '/kl'}, [flag],
        )

        assert result == [], (
            'One erroring project must not blind the filter to the healthy '
            f"project's covering task; got {result!r}"
        )

    # ---- (g) all projects fail --------------------------------------------

    @pytest.mark.asyncio
    async def test_all_projects_erroring_keeps_all_flags(self):
        """(g) EVERY project erroring → KEEP-all (today's single-project contract)."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(side_effect=RuntimeError('backend down'))

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': '/df', 'know_live': '/kl'}, [flag],
        )

        assert result == [flag], (
            'When EVERY known project errors the filter must fail-open to KEEP-all '
            f'(preserving the documented single-project contract); got {result!r}'
        )

    # ---- (h) degradation ---------------------------------------------------
    #
    # The taskmaster=None / known_projects=None / known_projects={} cases are
    # NOT repeated here (task 4381 amendment): they were verbatim copies of the
    # migrated originals in TestFilterAlreadyTrackedSystemicPatterns, which
    # exercise the very same guard through the very same signature — and two
    # identically-named tests in one module make `pytest -k <name>` ambiguous.
    # What IS unique to the cross-project shape is a known_projects map whose
    # ROOT is falsy, which build_known_projects_map can produce for a project
    # whose root cannot be resolved.

    @pytest.mark.asyncio
    async def test_falsy_project_root_keeps_all_flags_and_get_tasks_not_called(self):
        """(h) known_projects={'dark_factory': ''} → the project is unusable, so
        lookup_projects is empty and the filter degrades to KEEP-all with no I/O."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'dark_factory': ''}, [flag],
        )

        assert result == [flag], (
            'A falsy project root must degrade to a no-op KEEP-all rather than '
            f'querying an empty path; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()

    # ---- (i) scope guard preserved ----------------------------------------

    @pytest.mark.asyncio
    async def test_zero_candidates_issues_no_get_tasks_for_any_project_count(self):
        """(i) The zero-candidate scope guard stays AHEAD of all I/O.

        Bounds the added cost of fanning across N projects with 8 statuses:
        with no systemic_pattern 'never tracked' candidate present, the filter
        issues no taskmaster I/O at all.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        benign = {
            'task_id': '100',
            'category': 'stale_metadata',
            'flag_type': 'stale_metadata',
            'description': 'Task 100 has no deliverable.',
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})

        result = await filter_already_tracked_systemic_patterns(
            taskmaster,
            {'dark_factory': '/df', 'know_live': '/kl', 'other': '/ot'},
            [benign],
        )

        assert result == [benign], (
            f'A non-candidate flag must pass through unchanged; got {result!r}'
        )
        taskmaster.get_tasks.assert_not_called()


# ---------------------------------------------------------------------------
# task 4711 — widen _NEVER_TRACKED_PHRASES so the pointer-free cross-project
# filter reaches the "no fix task has been filed" complaint class
# ---------------------------------------------------------------------------


class TestNeverTrackedLexiconWidening:
    """Tests for task 4711: widen _NEVER_TRACKED_PHRASES to reach the "no fix
    task has been filed" complaint class — the wording of Leo's 2026-08-17
    ruling on gate 3841 (originating know_live flag e3527208 / task 598) —
    which the original five-phrase lexicon (all "never .../no tracked task"
    variants) does not match.

    RED until step-2 widens _NEVER_TRACKED_PHRASES.
    """

    #: MEASURED DROP fixture (task 4711 plan): 9 significant terms against
    #: _make_covering_task's title+description, coverage 0.889 (>= the
    #: default match_coverage=0.75), precision 0.800 (>= the default
    #: min_task_term_precision=0.2) — comfortably clears min_key_terms=4.
    #: Deliberately NOT the bare repro fragment 'no fix task has been filed
    #: for this recurring finding' from the task description: that fragment
    #: yields only 2 significant terms ({'fix', 'recurring'}, since
    #: 'filed'/'file'/'task'/'finding' are already _STOPWORDS), which is
    #: below min_key_terms=4 and is therefore KEPT unconditionally
    #: regardless of the lexicon — a drop assertion built on it could never
    #: pass.
    _DROP_DESCRIPTION = (
        'No fix task has been filed for this recurring pattern: the '
        'remediation payload omits the live workflow signals section.'
    )

    def _make_flag(self, description: str) -> dict:
        """A systemic_pattern finding, mirroring _make_never_tracked_flag's
        shape with *description* swapped in for the "no fix task has been
        filed" wrapper wording."""
        return {
            'task_id': None,
            'category': 'systemic_pattern',
            'flag_type': 'systemic_pattern',
            'description': description,
            'suggested_action': (
                'File a task to wire the live workflow signals into the '
                'remediation payload.'
            ),
        }

    def _make_covering_task(self, status: str = 'pending') -> dict:
        """A task whose title+description covers _DROP_DESCRIPTION's terms.

        Mirrors the module-level _covering_task shape, adapted to the
        remediation-payload prose
        (MEASURED: 10 task terms, 8 overlap with the 9 finding terms above).
        *status* is parameterised (default 'pending') so the
        permanent-silencing guard below can reuse this same covering-task
        prose with status='cancelled'.
        """
        return {
            'id': '3839',
            'status': status,
            'title': 'Wire live workflow signals into the remediation payload',
            'description': (
                'The remediation payload omits the live workflow signals '
                'section for this recurring pattern; wire the signals '
                'through.'
            ),
        }

    # ---- (1) unit: the widened phrase is recognised -----------------------

    def test_no_fix_task_has_been_filed_is_recognised_as_never_tracked_language(self):
        """(1) UNIT: asserts_never_tracked recognises the task-named
        originating phrasing directly, and _is_systemic_pattern_candidate
        reaches it via a realistic full-length flag description."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            _is_systemic_pattern_candidate,
        )

        from fused_memory.reconciliation.tracked_task_terms import asserts_never_tracked

        assert asserts_never_tracked('no fix task has been filed') is True

        flag = self._make_flag(self._DROP_DESCRIPTION)
        assert _is_systemic_pattern_candidate(flag) is True, (
            f'Expected the widened lexicon to reach {flag["description"]!r}'
        )

    # ---- (2) end-to-end: a foreign-project covering task drops the flag ---

    @pytest.mark.asyncio
    async def test_foreign_project_covering_task_drops_no_fix_task_filed_flag(self):
        """(2) END-TO-END: a non-cancelled covering task in a foreign known
        project drops the widened "no fix task has been filed" finding."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = self._make_flag(self._DROP_DESCRIPTION)
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [self._make_covering_task()],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'know_live': '/kl'}, [flag],
        )

        assert result == [], (
            'A non-cancelled covering task in a foreign known project must '
            f'DROP the widened "no fix task has been filed" finding; got {result!r}'
        )

    # ---- (3) permanent-silencing guard: cancelled-only coverage keeps -----

    @pytest.mark.asyncio
    async def test_cancelled_only_covering_task_does_not_drop_the_flag(self):
        """(a) PERMANENT-SILENCING GUARD: a CANCELLED-only covering task must
        NOT drop the widened finding — mirrors
        TestFilterAlreadyTrackedSystemicPatternsCrossProject's
        test_cancelled_task_returned_by_backend_does_not_drop_the_flag. A
        cancelled task means the work was explicitly abandoned, so letting
        it suppress would silence this complaint forever.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = self._make_flag(self._DROP_DESCRIPTION)
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [self._make_covering_task(status='cancelled')],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'know_live': '/kl'}, [flag],
        )

        assert result == [flag], (
            'A CANCELLED-only covering task must NOT drop the widened '
            f'"no fix task has been filed" finding; got {result!r}'
        )

    # ---- (4) precision-floor guard: below-coverage near-miss keeps --------

    #: MEASURED near-miss KEEP fixture (task 4711 plan): 13 significant
    #: terms, coverage 0.692 (< the default match_coverage=0.75), precision
    #: 0.750 — a genuine near-miss rather than a trivially-unrelated task at
    #: coverage 0.0, so this test actually exercises the match_coverage
    #: floor rather than passing vacuously.
    _NEAR_MISS_DESCRIPTION = (
        'This recurring finding has been reconfirmed across multiple '
        'cycles but no fix task has been filed: the remediation payload '
        'omits the live workflow signals section.'
    )

    def _make_near_miss_covering_task(self) -> dict:
        """A task that covers most, but not enough, of _NEAR_MISS_DESCRIPTION.

        MEASURED: 12 task terms, 9 overlap with the 13 finding terms above
        -> coverage 0.692 (below match_coverage=0.75), precision 0.750.
        """
        return {
            'id': '3839',
            'status': 'pending',
            'title': 'Wire live workflow signals into the remediation payload',
            'description': (
                "The remediation payload omits its live-workflow signals "
                "section; wire the live workflow signals through so the "
                "reconfirmed recurring finding is addressed."
            ),
        }

    @pytest.mark.asyncio
    async def test_below_coverage_near_miss_keeps_the_flag(self):
        """(b) PRECISION-FLOOR GUARD: a near-miss covering task below
        match_coverage must KEEP the widened finding, not drop it."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = self._make_flag(self._NEAR_MISS_DESCRIPTION)
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={
            'tasks': [self._make_near_miss_covering_task()],
        })

        result = await filter_already_tracked_systemic_patterns(
            taskmaster, {'know_live': '/kl'}, [flag],
        )

        assert result == [flag], (
            'A covering task below match_coverage must KEEP the widened '
            f'finding, not drop it; got {result!r}'
        )

    # ---- (5) negation-flip guard -------------------------------------------

    @pytest.mark.parametrize(
        'text',
        [
            'A fix task has been filed for this recurring finding (dark_factory 3839).',
            'A follow-up task has been filed and is pending.',
            'Task 3833 has been filed to cover this pattern.',
        ],
        ids=[
            'fix-task-has-been-filed',
            'follow-up-task-has-been-filed',
            'task-has-been-filed',
        ],
    )
    def test_negation_flip_text_is_not_a_candidate(self, text):
        """(c) NEGATION-FLIP GUARD: text announcing a task DOES exist must
        NOT be classified as never-tracked language — a dropped negation
        token would match the OPPOSITE claim and permanently silence a
        finding whose complaint is already answered."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            _is_systemic_pattern_candidate,
        )

        flag = self._make_flag(text)
        assert _is_systemic_pattern_candidate(flag) is False, (
            f'Expected {text!r} (a task DOES exist) to NOT be a never-tracked candidate'
        )

    # ---- (6) generic-term guard ---------------------------------------------

    @pytest.mark.parametrize(
        'text',
        [
            'The git working tree has untracked files that the operator decision path ignores.',
            'This flag has no task_id attached, so Stage 2 cannot route it.',
            # task 4711 review-amendment: these three pin the re-anchoring of
            # the bare 'no fix task' / 'no follow-up task' / 'not been
            # filed' entries — all three matched before they were narrowed
            # to '...has been' / 'task has not been filed'.
            'The flag has no fix task id recorded in metadata.',
            'No follow-up task ordering is enforced by the scheduler.',
            'The escalation record shows the decision has not been filed yet.',
        ],
        ids=[
            'git-untracked-files',
            'no-task-id-attached',
            'no-fix-task-id-recorded',
            'no-follow-up-task-ordering',
            'decision-not-been-filed',
        ],
    )
    def test_generic_term_text_is_not_a_candidate(self, text):
        """(d) GENERIC-TERM GUARD: unrelated systemic findings that happen to
        contain a bare generic term ('untracked', 'no task') must NOT be
        classified as never-tracked language. The last three cases pin the
        review-amendment narrowing (reviewer_comprehensive, task 4711
        amendment): 'no fix task' and 'no follow-up task' were bare-generic
        matches on non-complaint text, and 'not been filed' was not
        anchored to a task noun at all, so a finding about an unfiled
        escalation/decision/PR would have wrongly become a drop candidate.
        """
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            _is_systemic_pattern_candidate,
        )

        flag = self._make_flag(text)
        assert _is_systemic_pattern_candidate(flag) is False, (
            f'Expected {text!r} (an unrelated systemic finding) to NOT be a '
            'never-tracked candidate'
        )

    # ---- (7) structural invariant: every entry retains a negation token ---

    def test_every_lexicon_entry_retains_a_negation_token(self):
        """(b) STRUCTURAL INVARIANT: every _NEVER_TRACKED_PHRASES entry must
        contain at least one negation token ('no', 'never', 'not') as a
        whole word, so a future append that drops the negation fails at
        test time instead of silently inverting the filter's meaning — see
        the negation-flip guard above and the docstring on
        _NEVER_TRACKED_PHRASES.

        Word-boundary matching (reviewer_comprehensive, task 4711
        amendment): plain substring containment for 'no'/'not'/'never'
        would let a future entry like 'a fix task is now filed' or 'a fix
        task is known to be filed' pass this guard while asserting the
        OPPOSITE claim — 'no' is a substring of both 'now' and 'known'.
        \\b keeps the check honest about the tokens actually being
        standalone words, matching the docstring's 'no '/'never'/'not '
        spelling.

        First test in the repo to reference _NEVER_TRACKED_PHRASES directly.
        """
        import re

        from fused_memory.reconciliation.tracked_task_terms import _NEVER_TRACKED_PHRASES

        negation_token_re = re.compile(r'\b(?:no|never|not)\b')
        offenders = [
            phrase for phrase in _NEVER_TRACKED_PHRASES
            if not negation_token_re.search(phrase)
        ]
        assert offenders == [], (
            'Every _NEVER_TRACKED_PHRASES entry must contain a negation '
            f'token (no/never/not) as a whole word, or it can match the '
            f'OPPOSITE claim; offending entries: {offenders!r}'
        )

    # ---- (8) structural invariant: no entry is dead weight -----------------

    def test_no_lexicon_entry_is_a_substring_of_another(self):
        """(f) STRUCTURAL INVARIANT: no _NEVER_TRACKED_PHRASES entry is
        entirely subsumed by another entry. Any text matching a subsumed
        (longer) entry already matches the shorter one, so the longer
        entry would be dead weight in the frozenset and misleadingly imply
        it is doing independent work (reviewer_comprehensive,
        code-duplication, task 4711 amendment: 'no fix task has been
        filed' was dropped for exactly this reason — it was fully
        subsumed by 'no fix task has been'). Keeps future appends honest:
        a new entry that only widens an existing one should not be added
        as a separate literal.
        """
        from itertools import permutations

        from fused_memory.reconciliation.tracked_task_terms import _NEVER_TRACKED_PHRASES

        offenders = [
            (shorter, longer)
            for shorter, longer in permutations(_NEVER_TRACKED_PHRASES, 2)
            if shorter in longer
        ]
        assert offenders == [], (
            'Every _NEVER_TRACKED_PHRASES entry must do independent work; '
            'the following (shorter, longer) pairs make the longer entry '
            f'dead weight: {offenders!r}'
        )

    # ---- (9) test-coverage: every task-4711 phrase individually pinned -----

    @pytest.mark.parametrize(
        'phrase, sentence',
        [
            (
                'no task has been filed',
                'No task has been filed for this recurring configuration drift.',
            ),
            (
                'no fix task has been',
                'No fix task has been opened for this recurring failure mode.',
            ),
            (
                'no follow-up task has been',
                'No follow-up task has been created for this recurring alert.',
            ),
            (
                'no follow up task has been',
                'No follow up task has been created for this recurring alert.',
            ),
            (
                'no task exists',
                'No task exists to track this recurring configuration drift.',
            ),
            (
                'never been filed',
                'A fix for this recurring pattern has never been filed as a task.',
            ),
            (
                'task has not been filed',
                'A fix task has not been filed for this recurring pattern.',
            ),
        ],
        ids=[
            'no-task-has-been-filed',
            'no-fix-task-has-been',
            'no-follow-up-task-has-been-hyphenated',
            'no-follow-up-task-has-been-unhyphenated',
            'no-task-exists',
            'never-been-filed',
            'task-has-not-been-filed',
        ],
    )
    def test_each_task_4711_phrase_is_individually_recognised(self, phrase, sentence):
        """(g) TEST-COVERAGE: every task-4711 lexicon entry is exercised on
        its own, not just incidentally via _DROP_DESCRIPTION (which only
        ever routes through 'no fix task has been') — a typo in any other
        entry, e.g. 'no follow up task' vs 'no follow-up task', would
        otherwise ship silently (reviewer_comprehensive, test-coverage,
        task 4711 amendment). The two 'no follow up/-up task has been'
        cases also pin that BOTH the hyphenated and unhyphenated surface
        forms are needed, since matching does no punctuation
        normalisation.
        """
        from fused_memory.reconciliation.tracked_task_terms import asserts_never_tracked

        assert phrase in sentence.lower(), (
            f'Fixture bug: {phrase!r} must literally appear in {sentence!r}'
        )
        assert asserts_never_tracked(sentence) is True, (
            f'Expected asserts_never_tracked to recognise {phrase!r} via {sentence!r}'
        )


class TestSystemicPatternDropLog:
    """The systemic drop's INFO line names the project and task that covered it."""

    LOGGER = 'fused_memory.reconciliation.flag_filters.systemic_pattern'

    @pytest.mark.asyncio
    async def test_systemic_pattern_drop_log_names_the_matching_project(self, caplog):
        """matched_project_id is the whole reason project_id is threaded through
        the matcher — an operator must be able to see WHICH project covered it."""
        from fused_memory.reconciliation.flag_filters.systemic_pattern import (
            filter_already_tracked_systemic_patterns,
        )

        flag = _make_never_tracked_flag()
        covering = {
            'id': '4242',
            'title': 'Diff the project_status_correction cache against live get_statuses',
            'description': flag['description'],
            'status': 'pending',
        }
        taskmaster = AsyncMock()
        taskmaster.get_tasks = AsyncMock(return_value={'tasks': [covering]})

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            result = await filter_already_tracked_systemic_patterns(
                taskmaster, {'know_live': '/kl'}, [flag],
            )

        assert result == [], f'the covered finding must be dropped; got {result!r}'
        assert 'matched_project_id=know_live' in caplog.text, (
            f'the drop log must name the covering project; got {caplog.text!r}'
        )
        assert 'matched_task_id=4242' in caplog.text, (
            f'the drop log must name the covering task; got {caplog.text!r}'
        )
