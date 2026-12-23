"""Tests for the task-state refutation filters in fused_memory.reconciliation.flag_filters.task_state_refutations."""
from __future__ import annotations

import logging
from unittest.mock import AsyncMock

import pytest
from shared.task_statuses import TaskStatus

from fused_memory.backends.task_backend_errors import TaskmasterError, TaskNotFoundError
from fused_memory.reconciliation.flag_identity import FamilyMatch


class RenamedAbsence(TaskNotFoundError):
    """A different class name and no declaration of its own (PRD review-all-s14 B8)."""

# ---------------------------------------------------------------------------
# Step 7: confirm_task_absent fail-closed classifier (RED tests)
# ---------------------------------------------------------------------------


class TestConfirmTaskAbsent:
    """RED tests for confirm_task_absent(get_task_result) (step-7).

    confirm_task_absent is fail-closed: returns True ONLY when the result
    positively confirms the task does not exist (not-found error dict).
    Any present, inconclusive, or non-dict result returns False.
    """

    def test_true_for_not_found_error_dict(self):
        """Returns True when get_task returns the canonical not-found error dict.

        The sqlite backend raises TaskmasterError('TASKMASTER_TOOL_ERROR',
        'No tasks found for ID(s): N') on missing tasks; the server surfaces it
        as {'error': 'TASKMASTER_TOOL_ERROR: No tasks found for ID(s): N',
            'error_type': 'TaskmasterError'}.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        not_found = {
            'error': 'TASKMASTER_TOOL_ERROR: No tasks found for ID(s): 3438',
            'error_type': 'TaskmasterError',
        }
        assert confirm_task_absent(not_found) is True, (
            'confirm_task_absent must return True for canonical not-found error dict'
        )

    def test_true_for_not_found_lowercase_variant(self):
        """Returns True for case-insensitive variant of not-found message."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        not_found = {
            'error': 'TASKMASTER_TOOL_ERROR: no tasks found for id(s): 42',
            'error_type': 'TaskmasterError',
        }
        assert confirm_task_absent(not_found) is True, (
            'confirm_task_absent must return True for case-insensitive not-found message'
        )

    def test_false_for_present_task_dict(self):
        """Returns False when get_task returns a valid task record (task is present)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        task_record = {
            'id': '3438',
            'title': 'Some real task',
            'status': 'in-progress',
            'dependencies': [],
        }
        assert confirm_task_absent(task_record) is False, (
            'confirm_task_absent must return False when task record is present'
        )

    def test_false_for_generic_error_dict(self):
        """Returns False for a generic/inconclusive error dict (e.g. timeout, backend error)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        timeout_error = {
            'error': 'Connection timeout reaching Taskmaster backend',
            'error_type': 'TimeoutError',
        }
        assert confirm_task_absent(timeout_error) is False, (
            'confirm_task_absent must return False for inconclusive errors (fail-closed)'
        )

        backend_error = {
            'error': 'TASKMASTER_UNAVAILABLE: backend not reachable',
            'error_type': 'TaskmasterError',
        }
        assert confirm_task_absent(backend_error) is False, (
            'confirm_task_absent must return False for TASKMASTER_UNAVAILABLE (inconclusive)'
        )

    def test_false_for_none(self):
        """Returns False for None input (fail-closed)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        assert confirm_task_absent(None) is False, (
            'confirm_task_absent must return False for None (fail-closed)'
        )

    def test_false_for_empty_dict(self):
        """Returns False for empty dict (fail-closed)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        assert confirm_task_absent({}) is False, (
            'confirm_task_absent must return False for empty dict (fail-closed)'
        )

    def test_false_for_non_dict_inputs(self):
        """Returns False for non-dict inputs (str, int, list) — fail-closed."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        for bad in ['no tasks found for id(s)', 42, [], True]:
            assert confirm_task_absent(bad) is False, (
                f'confirm_task_absent must return False for non-dict {bad!r} (fail-closed)'
            )

    def test_true_for_tasknotfounderror_subclass(self):
        """Returns True for the TaskNotFoundError subclass's error_type name too.

        get_task's sqlite backend now raises the more-specific TaskNotFoundError
        subclass (task-2521) on a definitive zero-row absence, so the normalised
        {error, error_type} dict carries error_type == 'TaskNotFoundError' instead
        of the base 'TaskmasterError'. confirm_task_absent must accept both names
        so the reconciliation false-absence path does not fail-closed (stop
        confirming absence) for every genuinely-absent task after that change.

        RED: confirm_task_absent only accepts error_type == 'TaskmasterError', so
        the 'TaskNotFoundError' variant currently returns False.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            confirm_task_absent,
        )

        not_found = {
            'error': 'TASKMASTER_TOOL_ERROR: No tasks found for ID(s): 3',
            'error_type': 'TaskNotFoundError',
        }
        assert confirm_task_absent(not_found) is True, (
            'confirm_task_absent must return True for the TaskNotFoundError subclass '
            '(error_type widening for task-2521)'
        )

        # The base TaskmasterError case must still return True (unchanged).
        base = {
            'error': 'TASKMASTER_TOOL_ERROR: No tasks found for ID(s): 3',
            'error_type': 'TaskmasterError',
        }
        assert confirm_task_absent(base) is True, (
            'confirm_task_absent must still return True for the base TaskmasterError error_type'
        )


# ---------------------------------------------------------------------------
# Step 9: filter_false_absence_flags (RED tests)
# ---------------------------------------------------------------------------


class TestFilterFalseAbsenceFlags:
    """RED tests for async filter_false_absence_flags(taskmaster, project_root, flags) (step-9).

    Keeps an absence-type flag ONLY when get_task POSITIVELY confirms absence.
    All other cases (present, inconclusive, error, no task_id) use fail-closed semantics.
    """

    @pytest.mark.asyncio
    async def test_absence_flag_for_present_task_is_dropped(self):
        """Absence flag whose task is PRESENT (get_task returns a record) is DROPPED."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={
            'id': '3438', 'title': 'Real task', 'status': 'in-progress',
        })
        project_root = '/proj'

        flags = [{'task_id': '3438', 'flag_type': 'task_absent', 'description': 'looks absent'}]
        result = await filter_false_absence_flags(taskmaster, project_root, flags)

        assert result == [], (
            'Absence flag for a present task must be dropped (fail-closed)'
        )

    @pytest.mark.asyncio
    async def test_absence_flag_for_confirmed_absent_task_is_kept(self):
        """Absence flag whose task is confirmed ABSENT is KEPT.

        The REAL backend (sqlite_task_backend.py:497-499) RAISES TaskmasterError
        with 'No tasks found for ID(s): N' on absence — it does NOT return a dict.
        Only the MCP server wrapper (server/tools.py:1827-1829) converts that
        exception to the {error, error_type} dict.  The production self.taskmaster
        is the RAW TaskBackendProtocol, so filter_false_absence_flags must KEEP the
        flag when the raised exception's str() contains the not-found phrase.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(
            side_effect=TaskmasterError('TASKMASTER_TOOL_ERROR', 'No tasks found for ID(s): 9999')
        )
        project_root = '/proj'

        flag = {'task_id': '9999', 'flag_type': 'task_absent', 'description': 'ghost task'}
        result = await filter_false_absence_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'Absence flag for a confirmed-absent task must be kept when '
            'get_task raises the not-found TaskmasterError (real backend behavior). '
            'RED: current impl treats ALL raises as inconclusive and drops the flag.'
        )

    @pytest.mark.asyncio
    async def test_absence_flag_with_inconclusive_lookup_is_dropped(self):
        """Absence flag whose lookup is INCONCLUSIVE (generic error) is DROPPED (fail-closed)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={
            'error': 'Connection timeout', 'error_type': 'TimeoutError',
        })
        project_root = '/proj'

        flags = [{'task_id': '42', 'flag_type': 'phantom_task', 'description': 'maybe phantom'}]
        result = await filter_false_absence_flags(taskmaster, project_root, flags)

        assert result == [], (
            'Absence flag with inconclusive lookup must be dropped (fail-closed)'
        )

    @pytest.mark.asyncio
    async def test_absence_flag_when_get_task_raises_is_dropped(self):
        """Absence flag whose get_task raises a GENERIC exception is DROPPED (fail-closed).

        RuntimeError('backend down') does NOT contain 'No tasks found for ID(s)',
        so after normalizing to {error: str(exc), error_type: ...}, confirm_task_absent
        returns False → flag is dropped.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(side_effect=RuntimeError('backend down'))
        project_root = '/proj'

        flags = [{'task_id': '100', 'flag_type': 'orphaned_knowledge', 'description': 'orphan?'}]
        result = await filter_false_absence_flags(taskmaster, project_root, flags)

        assert result == [], (
            'Absence flag when get_task raises a generic exception must be dropped (fail-closed)'
        )

    @pytest.mark.asyncio
    async def test_absence_flag_when_get_task_raises_not_found_is_kept(self):
        """Absence flag whose get_task RAISES the not-found TaskmasterError is KEPT.

        This pins the fix for the production path: self.taskmaster is the RAW
        TaskBackendProtocol whose get_task RAISES TaskmasterError(
        'TASKMASTER_TOOL_ERROR', 'No tasks found for ID(s): N') on absence
        (sqlite_task_backend.py:497-499) rather than returning an {error} dict.

        The fix normalizes the exception as {error: str(exc), error_type: typename}
        and passes it to confirm_task_absent, which detects the not-found phrase and
        returns True → the flag is KEPT (task positively absent).

        RED against the current impl, which unconditionally drops every raise as
        inconclusive, making the KEEP path dead code in production.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(
            side_effect=TaskmasterError('TASKMASTER_TOOL_ERROR', 'No tasks found for ID(s): 9999')
        )
        project_root = '/proj'

        flags = [{'task_id': '9999', 'flag_type': 'task_absent', 'description': 'confirmed absent'}]
        result = await filter_false_absence_flags(taskmaster, project_root, flags)

        assert result == flags, (
            'Absence flag must be KEPT when get_task raises the not-found TaskmasterError '
            '(real sqlite backend behavior). '
            'RED: current impl treats ALL raises as inconclusive and drops this flag.'
        )

    @pytest.mark.asyncio
    async def test_non_absence_flag_is_kept_regardless_of_existence(self):
        """Non-absence flag is KEPT untouched regardless of get_task result."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        # get_task should NOT be called for non-absence flags
        taskmaster.get_task = AsyncMock(return_value={'id': '7', 'status': 'pending'})
        project_root = '/proj'

        non_absence_flag = {'task_id': '7', 'flag_type': 'missing_deliverable', 'description': 'no output'}
        result = await filter_false_absence_flags(taskmaster, project_root, [non_absence_flag])

        assert result == [non_absence_flag], (
            'Non-absence flag must pass through unchanged'
        )
        # get_task must NOT be called for non-absence flags
        taskmaster.get_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_absence_flag_without_task_id_is_kept_unchanged(self):
        """Absence flag missing task_id is KEPT unchanged (no task to evaluate)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock()
        project_root = '/proj'

        no_id_flag = {'flag_type': 'task_absent', 'description': 'no task_id set'}
        result = await filter_false_absence_flags(taskmaster, project_root, [no_id_flag])

        assert result == [no_id_flag], (
            'Absence flag without task_id must be kept (cannot evaluate absence)'
        )
        taskmaster.get_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_mixed_flags_processed_correctly(self):
        """Mixed list: absence-present dropped, absence-absent kept, non-absence kept.

        The id-200 leg now RAISES the not-found TaskmasterError (real backend behavior)
        instead of returning an {error} dict (MCP wrapper behavior).
        filter_false_absence_flags must normalise the raised exception to the same dict
        shape confirm_task_absent uses, so the absent-task flag is kept.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        project_root = '/proj'

        present_response = {'id': '100', 'title': 'Real', 'status': 'pending'}

        async def _mock_get_task(task_id, project_root, **_kw):
            if str(task_id) == '100':
                return present_response
            if str(task_id) == '200':
                # Real sqlite backend RAISES, not returns, on absence
                raise TaskmasterError('TASKMASTER_TOOL_ERROR', 'No tasks found for ID(s): 200')
            return {'error': 'unexpected', 'error_type': 'RuntimeError'}

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(side_effect=_mock_get_task)

        absent_for_present = {'task_id': '100', 'flag_type': 'task_absent', 'description': 'wrong'}
        absent_for_absent = {'task_id': '200', 'flag_type': 'phantom_task', 'description': 'ok'}
        non_absence = {'task_id': '999', 'flag_type': 'missing_deliverable', 'description': 'x'}
        no_id = {'flag_type': 'task_absent', 'description': 'no task_id'}

        flags = [absent_for_present, absent_for_absent, non_absence, no_id]
        result = await filter_false_absence_flags(taskmaster, project_root, flags)

        assert absent_for_present not in result, 'Flag for present task must be dropped'
        assert absent_for_absent in result, 'Flag for confirmed-absent task must be kept'
        assert non_absence in result, 'Non-absence flag must be kept'
        assert no_id in result, 'Absence flag without task_id must be kept'

    @pytest.mark.asyncio
    async def test_absence_flag_when_get_task_raises_tasknotfounderror_is_kept(self):
        """Absence flag whose get_task RAISES TaskNotFoundError is KEPT.

        task-2521 changes the sqlite backend's get_task to raise the more
        specific TaskNotFoundError subclass (instead of the base TaskmasterError)
        on a definitive zero-row absence. filter_false_absence_flags normalises
        the raised exception's type name into the {error, error_type} dict passed
        to confirm_task_absent, so this pins that the widened classifier keeps
        the flag for the new subclass — guarding against the reconciliation
        false-absence path silently fail-closing (never confirming absence, so
        orphaned knowledge edges for removed tasks are never deleted) after the
        sqlite backend change.

        RED: confirm_task_absent does not yet accept error_type ==
        'TaskNotFoundError', so the flag is dropped as inconclusive.
        """
        from fused_memory.backends.task_backend_errors import TaskNotFoundError
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(
            side_effect=TaskNotFoundError('9999', tag='master')
        )
        project_root = '/proj'

        flag = {'task_id': '9999', 'flag_type': 'task_absent', 'description': 'confirmed absent'}
        result = await filter_false_absence_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'Absence flag must be KEPT when get_task raises TaskNotFoundError '
            '(task-2521 sqlite backend behavior). '
            "RED: confirm_task_absent does not yet accept error_type == "
            "'TaskNotFoundError', so the flag is dropped."
        )

    @pytest.mark.asyncio
    async def test_absence_flag_when_get_task_raises_a_renamed_not_found_error_is_kept(self):
        """B8 on the recon path: a renamed TaskNotFoundError subclass still confirms absence.

        The raised exception is normalised to its declared wire code, so a
        subclass under another class name keeps TaskNotFoundError's code and
        the task_absent flag is positively confirmed (task 6719).
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(side_effect=RenamedAbsence('9999', tag='master'))

        flag = {'task_id': '9999', 'flag_type': 'task_absent', 'description': 'confirmed absent'}
        result = await filter_false_absence_flags(taskmaster, '/proj', [flag])

        assert result == [flag]

    def test_the_absence_vocabulary_is_an_exact_family(self):
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            TASK_ABSENCE_FAMILY,
        )

        assert TASK_ABSENCE_FAMILY.match is FamilyMatch.EXACT
        assert TASK_ABSENCE_FAMILY.spellings == {
            'task_absent', 'phantom_task', 'orphaned_knowledge',
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'respelled', ['Task_Absent', 'task-absent', 'absent_task', 'Orphaned Knowledge'],
    )
    async def test_a_respelled_absence_flag_is_kept_unchecked(self, respelled):
        """EXACT: a respelling is not a member, so no lookup can drop it."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'id': '3438', 'status': 'pending'})
        flag = {'task_id': '3438', 'flag_type': respelled, 'description': 'looks absent'}

        result = await filter_false_absence_flags(taskmaster, '/proj', [flag])

        assert result == [flag]
        taskmaster.get_task.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_possible_drift_log_names_the_family_and_only_the_outside_spelling(
        self, caplog,
    ):
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_false_absence_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'id': '3438', 'status': 'pending'})
        flags = [
            {'task_id': '3438', 'flag_type': 'task_absent_suspected'},
            {'task_id': '3438', 'flag_type': 'task_absent'},
        ]

        with caplog.at_level(logging.INFO, logger='fused_memory.reconciliation.flag_identity'):
            await filter_false_absence_flags(taskmaster, '/proj', flags)

        drift = [
            r.getMessage()
            for r in caplog.records
            if 'false_absence_filter_possible_drift' in r.getMessage()
        ]
        assert len(drift) == 1, drift
        assert drift[0].startswith('reconciliation.false_absence_filter_possible_drift ')
        assert 'family=task_absence' in drift[0]
        assert "unmatched_flag_types=['task_absent_suspected']" in drift[0]


# ---------------------------------------------------------------------------
# task-1725 step-1 — RED: filter_terminal_metadata_flags basic tests
# ---------------------------------------------------------------------------


class TestFilterTerminalMetadataFlags:
    """RED tests for async filter_terminal_metadata_flags(taskmaster, project_root, flags).

    A stale_metadata/task_metadata_stale flag for a terminal (cancelled or done)
    task must be DROPPED before dedup_flags sees it.  Non-metadata flags for
    terminal tasks must pass through unchanged (scope guard).
    """

    @pytest.mark.asyncio
    async def test_cancelled_task_stale_metadata_flag_is_dropped(self):
        """stale_metadata flag for a CANCELLED task is DROPPED."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'stale_metadata flag for a cancelled task must be dropped '
            '(task 1703 is cancelled — no execution-time need for cleaned metadata)'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', list(TaskStatus), ids=lambda s: s.value)
    async def test_stale_metadata_flag_is_dropped_iff_task_status_is_terminal(self, status):
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': status.value})
        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}

        result = await filter_terminal_metadata_flags(taskmaster, '/proj', [flag])

        is_terminal = status in (TaskStatus.DONE, TaskStatus.CANCELLED)
        assert result == ([] if is_terminal else [flag])

    @pytest.mark.asyncio
    async def test_active_task_stale_metadata_flag_is_kept(self):
        """stale_metadata flag for an ACTIVE (pending) task is KEPT."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'pending'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'stale_metadata flag for an active (pending) task must be kept '
            '(task may still have execution-time need for metadata)'
        )

    @pytest.mark.asyncio
    async def test_non_metadata_flag_for_cancelled_task_is_kept(self):
        """Non-metadata flag (orphaned_knowledge) for a cancelled task is KEPT (scope guard).

        filter_terminal_metadata_flags targets ONLY stale_metadata-type flags;
        other flag types for terminal tasks must pass through untouched.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'orphaned_knowledge'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'orphaned_knowledge flag for a cancelled task must NOT be dropped; '
            'filter_terminal_metadata_flags only suppresses stale_metadata-type flags'
        )
        # get_task must NOT be called for non-metadata flags (out of scope)
        taskmaster.get_task.assert_not_called()

    # ---- edge cases added in step-3 ----------------------------------------

    @pytest.mark.asyncio
    async def test_done_task_stale_metadata_flag_is_dropped(self):
        """stale_metadata flag for a DONE task is DROPPED (done is terminal too)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'done'})
        project_root = '/proj'

        flag = {'task_id': '42', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'stale_metadata flag for a done task must be dropped '
            '(done is terminal — no future execution to consume the metadata)'
        )

    @pytest.mark.asyncio
    async def test_get_task_raising_keeps_flag(self):
        """get_task raising an exception → KEEP the flag (fail-safe)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(side_effect=RuntimeError('backend down'))
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'get_task raising must KEEP the flag (fail-safe: only drop on positively '
            'confirmed terminal status)'
        )

    @pytest.mark.asyncio
    async def test_get_task_returning_non_dict_keeps_flag(self):
        """get_task returning a non-dict (e.g. None) → KEEP the flag (fail-safe)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value=None)
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'Non-dict get_task result must KEEP the flag (fail-safe: unknown status)'
        )

    @pytest.mark.asyncio
    async def test_get_task_returning_dict_without_status_keeps_flag(self):
        """get_task returning a dict with no 'status' key → 'unknown' status → KEEP."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'id': '1703', 'title': 'Old task'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'Missing status key should result in unknown status → KEEP the flag'
        )

    @pytest.mark.asyncio
    async def test_get_task_returning_non_terminal_status_keeps_flag(self):
        """get_task returning a non-terminal status ('in-progress') → KEEP."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'in-progress'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'in-progress status is not terminal → flag must be kept'
        )

    @pytest.mark.asyncio
    async def test_nested_data_status_cancelled_drops_flag(self):
        """Status under {'data': {'status': 'cancelled'}} is extracted and causes DROP."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'data': {'status': 'cancelled'}})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'Status nested under data.status must be extracted; cancelled → DROP'
        )

    @pytest.mark.asyncio
    async def test_passthrough_when_taskmaster_is_none(self):
        """No-op pass-through when taskmaster is None — get_task must not be called."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})
        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}

        result = await filter_terminal_metadata_flags(None, '/proj', [flag])

        assert result == [flag], 'None taskmaster must pass all flags through unchanged'
        taskmaster.get_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_passthrough_when_project_root_is_empty(self):
        """No-op pass-through when project_root is '' — get_task must not be called."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})
        flag = {'task_id': '1703', 'flag_type': 'stale_metadata'}

        result = await filter_terminal_metadata_flags(taskmaster, '', [flag])

        assert result == [flag], 'Empty project_root must pass all flags through unchanged'
        taskmaster.get_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_stale_metadata_flag_with_no_task_id_passes_through(self):
        """stale_metadata flag with task_id=None passes through without get_task call."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock()
        project_root = '/proj'

        flag = {'task_id': None, 'flag_type': 'stale_metadata'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'stale_metadata flag with task_id=None must pass through unchanged '
            '(no task to look up)'
        )
        taskmaster.get_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_task_metadata_stale_alias_also_dropped(self):
        """task_metadata_stale (the task-title spelling) is treated the same as stale_metadata."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})
        project_root = '/proj'

        flag = {'task_id': '1703', 'flag_type': 'task_metadata_stale'}
        result = await filter_terminal_metadata_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'task_metadata_stale alias must also be dropped for cancelled tasks'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'flag_type',
        ['Stale-Metadata', 'metadata_stale', 'Task Metadata Stale', 'STALE_TASK_METADATA'],
    )
    async def test_canonical_variant_spellings_are_dropped_for_a_terminal_task(self, flag_type):
        """A case/separator/word-order respelling of a known spelling is checked and dropped.

        This widening (task 6005) is intentional: the filter matches through
        STALE_METADATA_FAMILY, and the drop still requires a live terminal status.
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_task = AsyncMock(return_value={'status': 'cancelled'})

        flag = {'task_id': '1703', 'flag_type': flag_type}
        result = await filter_terminal_metadata_flags(taskmaster, '/proj', [flag])

        assert result == []
        taskmaster.get_task.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_possible_drift_log_keeps_its_event_name_and_names_the_family(self, caplog):
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_terminal_metadata_flags,
        )

        flags = [
            {'task_id': None, 'flag_type': 'stale_task_reference'},
            {'task_id': None, 'flag_type': 'Stale_Metadata'},
            {'task_id': None, 'flag_type': 'orphaned_knowledge'},
        ]

        with caplog.at_level(logging.INFO, logger='fused_memory.reconciliation.flag_identity'):
            await filter_terminal_metadata_flags(AsyncMock(), '/proj', flags)

        drift = [
            r.getMessage()
            for r in caplog.records
            if 'terminal_metadata_filter_possible_drift' in r.getMessage()
        ]
        assert len(drift) == 1, drift
        assert drift[0].startswith('reconciliation.terminal_metadata_filter_possible_drift ')
        assert 'family=stale_metadata' in drift[0]
        assert "unmatched_flag_types=['stale_task_reference']" in drift[0]


# ---------------------------------------------------------------------------
# task-3007 step-1 — filter_stale_bulk_get_statuses_flags
# ---------------------------------------------------------------------------


class TestFilterStaleBulkGetStatusesFlags:
    """RED tests for async filter_stale_bulk_get_statuses_flags(taskmaster, project_root, flags).

    The recurring ``stale_bulk_get_statuses_recurrence`` flag is a misdiagnosis
    of benign capture-time-vs-live read-skew in the reconciliation harness (the
    cycle-start unscoped census is frozen and compared against live reads minutes
    later).  This filter re-runs the flag's OWN A/B claim LIVE — a fresh unscoped
    ``get_statuses(project_root)`` and a fresh scoped
    ``get_statuses(project_root, ids=[tid])`` — and DROPS the flag iff the two now
    AGREE on the cited task (proving the alleged divergence was a capture-time
    artifact that does not reproduce).

    Fail-CLOSED (KEEP) on: a live-reproduced divergence, a cited status
    absent/None on either read, a read error, a missing task_id, or falsy
    taskmaster/project_root — so a genuine backend regression is never silenced.
    """

    @staticmethod
    def _statuses_stub(bulk, scoped):
        """AsyncMock side_effect keyed on the ``ids`` kwarg.

        Returns *bulk* for the unscoped bulk census call (``ids is None``) and
        *scoped* for the scoped re-verification call (``ids=[tid]``), so the stub
        is robust to the order in which the filter issues the two reads.
        """
        def _fake(project_root, ids=None, tag=None):
            return scoped if ids is not None else bulk
        return _fake

    @pytest.mark.asyncio
    async def test_agreement_drops_flag(self):
        """(a) DROP when live unscoped and scoped get_statuses AGREE on the cited task."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'flag must be DROPPED when live unscoped and scoped get_statuses agree '
            'on the cited task (the alleged divergence does not reproduce → benign '
            'capture-time read-skew artifact)'
        )

    @pytest.mark.asyncio
    async def test_live_divergence_keeps_flag(self):
        """(b) KEEP when live unscoped and scoped reads DISAGREE (live-reproduced divergence)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'pending'}, {'2992': 'done'})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'flag must be KEPT when the live A/B reads still disagree — a genuine '
            'backend regression must never be silenced (fail-closed)'
        )

    @pytest.mark.asyncio
    async def test_get_statuses_raising_keeps_flag(self):
        """(c) KEEP when get_statuses raises (fail-safe)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(side_effect=RuntimeError('backend down'))
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'get_statuses raising must KEEP the flag (fail-safe: only drop on '
            'positively confirmed live agreement)'
        )

    @pytest.mark.asyncio
    async def test_cited_status_absent_on_bulk_keeps_flag(self):
        """(d) KEEP when the cited status is absent from the bulk read (None)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({}, {'2992': 'done'})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'a cited status absent from the bulk read (None) must KEEP the flag — '
            'agreement cannot be positively confirmed'
        )

    @pytest.mark.asyncio
    async def test_cited_status_absent_on_scoped_keeps_flag(self):
        """(d) KEEP when the cited status is absent from the scoped read (None)."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'a cited status absent from the scoped read (None) must KEEP the flag — '
            "'done' != None is a divergence, not agreement"
        )

    @pytest.mark.asyncio
    async def test_flag_without_task_id_passes_through_without_read(self):
        """(e) KEEP a matching flag that has no task_id, with NO get_statuses call."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock()
        project_root = '/proj'

        flag = {'task_id': None, 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'a stale_bulk_get_statuses_recurrence flag with task_id=None must pass '
            'through unchanged (no task to re-verify)'
        )
        taskmaster.get_statuses.assert_not_called()

    @pytest.mark.asyncio
    async def test_non_matching_flag_type_passes_through_without_read(self):
        """(f) A non-matching flag_type passes through untouched, with NO get_statuses call."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'orphaned_knowledge'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [flag], (
            'a non-matching flag_type must pass through untouched; this filter only '
            'targets the stale_bulk_get_statuses family'
        )
        taskmaster.get_statuses.assert_not_called()

    @pytest.mark.asyncio
    async def test_family_variant_spelling_is_matched_and_dropped(self):
        """(g) A case/separator/word-order variant of the flag_type still matches and DROPS."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        project_root = '/proj'

        # Same token multiset as 'stale_bulk_get_statuses_recurrence' — reordered,
        # re-cased, and hyphen-separated — must collapse to the same family.
        flag = {'task_id': '2992', 'flag_type': 'Bulk-Get-Statuses-Stale-Recurrence'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [], (
            'a family-variant spelling (via canonical_flag_type_family) must still be '
            'matched and DROPPED on live agreement'
        )

    @pytest.mark.asyncio
    async def test_recurrence_less_alias_is_matched_and_dropped(self):
        """(g, cont.) The recurrence-less alias 'stale_bulk_get_statuses' is also matched."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        project_root = '/proj'

        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses'}
        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, [flag])

        assert result == [], (
            "the recurrence-less alias 'stale_bulk_get_statuses' must also be matched "
            'and DROPPED on live agreement'
        )

    @pytest.mark.asyncio
    async def test_passthrough_when_taskmaster_is_none(self):
        """(h) No-op pass-through when taskmaster is None — get_statuses not called."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}

        result = await filter_stale_bulk_get_statuses_flags(None, '/proj', [flag])

        assert result == [flag], 'None taskmaster must pass all flags through unchanged'
        taskmaster.get_statuses.assert_not_called()

    @pytest.mark.asyncio
    async def test_passthrough_when_project_root_is_empty(self):
        """(h) No-op pass-through when project_root is '' — get_statuses not called."""
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(
            side_effect=self._statuses_stub({'2992': 'done'}, {'2992': 'done'})
        )
        flag = {'task_id': '2992', 'flag_type': 'stale_bulk_get_statuses_recurrence'}

        result = await filter_stale_bulk_get_statuses_flags(taskmaster, '', [flag])

        assert result == [flag], 'Empty project_root must pass all flags through unchanged'
        taskmaster.get_statuses.assert_not_called()

    @pytest.mark.asyncio
    async def test_mixed_flags_position_mapping_drops_only_agreeing(self):
        """Multi-flag input exercises gather / zip(strict) / results_by_pos mapping.

        A mixed list [non-matching, stale-agree, stale-diverge, stale-no-task-id]
        must drop EXACTLY the agreeing matching flag while keeping the other three
        in their original order — proving the check_positions↔lookup_results
        pairing stays aligned when matching and non-matching flags interleave
        (a mis-mapping would drop the wrong flag).  Reads must be issued only for
        the two task-bearing matching flags, and the shared unscoped census must
        be read exactly once (hoisted out of the per-task gather).
        """
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        # Live census: task 100 agrees (done/done → DROP); task 200 diverges
        # (pending/done → KEEP).  999 is present but its flag is non-matching, so
        # it must never be scoped-read.
        bulk_census = {'100': 'done', '200': 'pending', '999': 'in-progress'}
        scoped_map = {'100': 'done', '200': 'done'}

        def _fake(project_root_arg, ids=None, tag=None):
            if ids is None:
                return dict(bulk_census)
            return {tid: scoped_map[tid] for tid in ids if tid in scoped_map}

        taskmaster = AsyncMock()
        taskmaster.get_statuses = AsyncMock(side_effect=_fake)
        project_root = '/proj'

        non_matching = {'task_id': '999', 'flag_type': 'orphaned_knowledge'}
        stale_agree = {'task_id': '100', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        stale_diverge = {'task_id': '200', 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        stale_no_task_id = {'task_id': None, 'flag_type': 'stale_bulk_get_statuses_recurrence'}
        flags = [non_matching, stale_agree, stale_diverge, stale_no_task_id]

        result = await filter_stale_bulk_get_statuses_flags(taskmaster, project_root, flags)

        assert result == [non_matching, stale_diverge, stale_no_task_id], (
            'only the agreeing matching flag (task 100) must be dropped; the '
            'non-matching, diverging, and no-task-id flags survive in original '
            'order — a position mis-mapping would drop the wrong flag'
        )

        calls = taskmaster.get_statuses.call_args_list
        bulk_calls = [c for c in calls if c.kwargs.get('ids') is None]
        scoped_ids = sorted(
            c.kwargs.get('ids') for c in calls if c.kwargs.get('ids') is not None
        )
        assert len(bulk_calls) == 1, (
            'the unscoped bulk census must be read exactly once and shared across '
            'both scoped re-checks (not re-fetched per matching flag)'
        )
        assert scoped_ids == [['100'], ['200']], (
            'scoped reads must be issued only for the two task-bearing matching '
            'flags (100, 200) — never for the non-matching (999) or no-task-id flag'
        )

    @pytest.mark.asyncio
    async def test_possible_drift_log_keeps_its_event_name_and_names_the_family(self, caplog):
        from fused_memory.reconciliation.flag_filters.task_state_refutations import (
            filter_stale_bulk_get_statuses_flags,
        )

        taskmaster = AsyncMock()
        flags = [
            {'task_id': None, 'flag_type': 'get_statuses_latency_regression'},
            {'task_id': None, 'flag_type': 'Bulk-Get-Statuses-Stale'},
        ]

        with caplog.at_level(logging.INFO, logger='fused_memory.reconciliation.flag_identity'):
            await filter_stale_bulk_get_statuses_flags(taskmaster, '/proj', flags)

        drift = [
            r.getMessage()
            for r in caplog.records
            if 'stale_bulk_get_statuses_filter_possible_drift' in r.getMessage()
        ]
        assert len(drift) == 1, drift
        assert drift[0].startswith(
            'reconciliation.stale_bulk_get_statuses_filter_possible_drift '
        )
        assert 'family=stale_bulk_get_statuses' in drift[0]
        assert "unmatched_flag_types=['get_statuses_latency_regression']" in drift[0]
        taskmaster.get_statuses.assert_not_awaited()
