"""The single-record mutation contract of EscalationQueue, through its public mutators.

Every mutator of one record runs as lock, locate, parse, tier-check, mutate,
write. These tests pin that contract's boundary rows from the outside:

- two processes amending one record lose no update;
- a pending-tier mutator never touches an archived record, nor writes a copy
  of it back into the queue root;
- a pending-tier mutator refuses a terminal record that a failed archive move
  left in the root;
- a terminal-tier mutator refuses a pending record;
- an unparseable record is answered with each mutator's "nothing" shape;
- a mutation that changes nothing writes nothing.
"""

from __future__ import annotations

import ast
import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _raw_records import raw_record_text
from shared import escalation_layout
from shared.testing_own_time import exited_unreaped, wait_on_own_time

import escalation.queue as queue_module
from escalation.amendments import MAX_AMENDMENTS
from escalation.models import Escalation
from escalation.queue import ClaimResult, EscalationQueue, MutationResult

pytestmark = pytest.mark.medium

_CHILD_SCRIPT = Path(__file__).parent / '_concurrent_queue_child.py'

#: CPU seconds of its own one amending child may spend before the test calls it
#: hung. Bounded on the child's own time, so a loaded host cannot expire it.
_CHILD_OWN_TIME_BUDGET_S = 25.0


def _seed(queue: EscalationQueue, *, task_id: str = 'task-1', level: int = 0) -> Escalation:
    return seed_escalation(
        queue, level=level, task_id=task_id, agent_role='orchestrator',
        summary='mutation contract record', category='design_concern',
        root_cause='seeded root cause',
    )


def _root_file(queue: EscalationQueue, escalation_id: str) -> Path:
    return queue.queue_dir / f'{escalation_id}.json'


def _tmp_files(queue: EscalationQueue) -> list[Path]:
    return sorted(queue.queue_dir.glob('*.tmp'))


#: Every single-record mutator, called with arguments that would mutate a
#: pending record, paired with the "nothing happened" answer it gives when
#: there is no record for it to mutate.
_PENDING_TIER_CALLS: dict[str, tuple[Callable[[EscalationQueue, str], Any], Any]] = {
    'stamp_triage': (lambda q, i: q.stamp_triage(i, triaged_by='w', triage_note='n'), None),
    'declare_pin': (lambda q, i: q.declare_pin(i, declared_by=['gate'], reason='r'), None),
    'claim_policy_class': (
        lambda q, i: q.claim_policy_class(
            i, policy_class='p', claimed_by='c', refuse=lambda _esc: None,
        ),
        ClaimResult(record=None, refusal=None),
    ),
    'release_policy_class': (
        lambda q, i: q.release_policy_class(i, refuse=lambda _esc: None),
        ClaimResult(record=None, refusal=None),
    ),
    'release_merge_halt': (lambda q, i: q.release_merge_halt(i, note='n'), None),
    'refresh_pending': (
        lambda q, i: q.refresh_pending(i, level=0, summary='s', detail='d'), None,
    ),
    'add_members_to_l2': (lambda q, i: q.add_members_to_l2(i, ['m']), None),
    'attach_dedupe_child': (lambda q, i: q.attach_dedupe_child(i, 'c'), None),
}


def _amend_status(queue: EscalationQueue, escalation_id: str) -> str:
    return queue.amend(escalation_id, summary='new framing')['status']


class TestConcurrentAmendLosesNoUpdate:
    """Boundary row 4: two OS processes amending one record."""

    def test_every_amendment_from_both_processes_survives(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        # Both processes' amendments must fit under the cap, so a trim cannot
        # hide a lost update.
        count = MAX_AMENDMENTS // 2
        assert count * 2 <= MAX_AMENDMENTS

        env = os.environ.copy()
        src_path = str(Path(__file__).parent.parent / 'src')
        existing = env.get('PYTHONPATH', '')
        env['PYTHONPATH'] = f'{src_path}:{existing}' if existing else src_path
        child_args = [sys.executable, str(_CHILD_SCRIPT), str(queue.queue_dir)]

        proc_a = subprocess.Popen(child_args + ['amend', esc.id, 'a', str(count)], env=env)
        proc_b = subprocess.Popen(child_args + ['amend', esc.id, 'b', str(count)], env=env)
        rc_a = rc_b = None
        try:
            for proc in (proc_a, proc_b):
                wait_on_own_time(
                    proc.pid,
                    lambda proc=proc: exited_unreaped(proc.pid),
                    budget=_CHILD_OWN_TIME_BUDGET_S,
                )
            rc_a = proc_a.wait()
            rc_b = proc_b.wait()
        finally:
            for proc in (proc_a, proc_b):
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        assert rc_a == 0, f'child A exited rc={rc_a}'
        assert rc_b == 0, f'child B exited rc={rc_b}'

        record = queue.get(esc.id)
        assert record is not None
        summaries = {a.get('summary') for a in record.amendments}
        expected = {f'a-{i}' for i in range(count)} | {f'b-{i}' for i in range(count)}
        assert expected - summaries == set(), 'lost amendment(s) to a concurrent RMW'
        assert len(record.amendments) == count * 2


class TestArchivedRecordIsNeverTouched:
    """Boundary row 5: a pending-tier mutator on an archived record."""

    @pytest.fixture
    def archived(self, tmp_path: Path) -> tuple[EscalationQueue, str, Path, bytes]:
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        assert queue.resolve(esc.id, 'done') is not None
        [archived_path] = (queue.queue_dir / escalation_layout.ARCHIVE_SUBDIR).rglob(f'{esc.id}.json')
        assert not _root_file(queue, esc.id).exists()
        return queue, esc.id, archived_path, archived_path.read_bytes()

    @pytest.mark.parametrize('name', sorted(_PENDING_TIER_CALLS))
    def test_mutator_answers_nothing_and_writes_nothing(self, archived, name: str):
        queue, esc_id, archived_path, before = archived
        call, nothing = _PENDING_TIER_CALLS[name]

        assert call(queue, esc_id) == nothing

        assert archived_path.read_bytes() == before
        assert not _root_file(queue, esc_id).exists(), 'archived record resurrected into the root'
        assert _tmp_files(queue) == []

    @pytest.mark.parametrize('name', sorted(_PENDING_TIER_CALLS))
    def test_mutator_never_looks_into_the_archive(self, archived, monkeypatch, name: str):
        """A root miss is answered from the root alone, without an archive walk.

        A pending record lives only in the root, so the archive cannot change
        the answer, and locating into it can rglob the whole archive under the
        per-id lock. add_members_to_l2 and attach_dedupe_child run on the
        orchestrator's event loop, where that walk would stall it. No public
        surface shows whether the archive was searched, so this spies on the
        one private seam that searches it, ``_locate_path``.
        """
        queue, esc_id, _archived_path, _before = archived
        located: list[str] = []
        real_locate = queue._locate_path

        def spy(escalation_id: str) -> Path | None:
            located.append(escalation_id)
            return real_locate(escalation_id)

        monkeypatch.setattr(queue, '_locate_path', spy)
        call, nothing = _PENDING_TIER_CALLS[name]

        assert call(queue, esc_id) == nothing
        assert call(queue, 'esc-absent-1') == nothing

        assert located == []

    def test_amend_answers_not_found(self, archived):
        queue, esc_id, archived_path, before = archived

        assert _amend_status(queue, esc_id) == 'not_found'

        assert archived_path.read_bytes() == before
        assert not _root_file(queue, esc_id).exists()
        assert _tmp_files(queue) == []


class TestTerminalRecordLeftInRootIsRefused:
    """A terminal record that a failed archive move left in the queue root.

    add_members_to_l2 and attach_dedupe_child promise to refuse closed
    parents; this pins that they refuse one that is still in the root.
    """

    @pytest.mark.parametrize('name', ['add_members_to_l2', 'attach_dedupe_child'])
    def test_fold_into_terminal_root_record_is_refused(self, tmp_path: Path, name: str):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue, level=2)
        esc.status = 'resolved'
        esc.resolution = 'closed, but the archive move failed'
        esc.resolved_at = '2026-12-15T00:00:00+00:00'
        root = _root_file(queue, esc.id)
        root.write_text(esc.to_json())
        before = root.read_bytes()
        call, nothing = _PENDING_TIER_CALLS[name]

        assert call(queue, esc.id) == nothing

        assert root.read_bytes() == before


class TestTerminalTierRefusesPending:
    """patch_resolution_metadata and note_suppressed_refile act on closed records only."""

    _CALLS: dict[str, Callable[[EscalationQueue, str], Any]] = {
        'patch_resolution_metadata': lambda q, i: q.patch_resolution_metadata(
            i, resolution_turns=3,
        ),
        'note_suppressed_refile': lambda q, i: q.note_suppressed_refile(i),
    }

    @pytest.mark.parametrize('name', sorted(_CALLS))
    def test_pending_record_is_refused(self, tmp_path: Path, name: str):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        root = _root_file(queue, esc.id)
        before = root.read_bytes()

        assert self._CALLS[name](queue, esc.id) is None

        assert root.read_bytes() == before
        assert _tmp_files(queue) == []

    @pytest.mark.parametrize('name', sorted(_CALLS))
    def test_missing_record_answers_none(self, tmp_path: Path, name: str):
        queue = EscalationQueue(tmp_path / 'queue')

        assert self._CALLS[name](queue, 'esc-absent-1') is None


#: Every single-record mutator over an unparseable record, and its "nothing" answer.
_ALL_MUTATOR_CALLS: dict[str, tuple[Callable[[EscalationQueue, str], Any], Any]] = {
    **_PENDING_TIER_CALLS,
    'amend': (_amend_status, 'not_found'),
    'patch_resolution_metadata': (
        lambda q, i: q.patch_resolution_metadata(i, resolution_turns=3), None,
    ),
    'note_suppressed_refile': (lambda q, i: q.note_suppressed_refile(i), None),
    'resolve': (lambda q, i: q.resolve(i, 'done'), None),
    'park': (lambda q, i: q.park(i, 'parked'), None),
    'record_unidentified_act': (
        lambda q, i: q.record_unidentified_act(i, tool='stamp_triage', action=None, level=0),
        MutationResult('unparseable', None),
    ),
}


def _not_json(valid: bytes) -> bytes:
    return b'{not json at all'


def _unknown_status(valid: bytes) -> bytes:
    """Valid JSON whose status is outside the vocabulary (task 9687)."""
    return raw_record_text(Escalation.from_json(valid.decode()), status='superseded').encode()


class TestUnparseableRecord:
    @pytest.mark.parametrize('corrupt', [_not_json, _unknown_status], ids=['not-json', 'unknown-status'])
    @pytest.mark.parametrize('name', sorted(_ALL_MUTATOR_CALLS))
    def test_mutator_answers_nothing_and_writes_nothing(
        self, tmp_path: Path, name: str, corrupt: Callable[[bytes], bytes],
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        root = _root_file(queue, esc.id)
        bad = corrupt(root.read_bytes())
        root.write_bytes(bad)
        call, nothing = _ALL_MUTATOR_CALLS[name]

        assert call(queue, esc.id) == nothing

        assert root.read_bytes() == bad
        assert _tmp_files(queue) == []


class TestUnchangedWritesNothing:
    def test_repeat_amend_is_repeat_framing_and_leaves_the_file(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        assert queue.amend(esc.id, summary='a ruling')['status'] == 'amended'
        root = _root_file(queue, esc.id)
        inode_before = root.stat().st_ino
        bytes_before = root.read_bytes()

        result = queue.amend(esc.id, summary='a ruling')

        assert result['status'] == 'repeat_framing'
        assert result['escalation'] is not None
        # Every write is tmp + rename, so any write, even of identical bytes,
        # gives the path a new inode; mtime is too coarse to see one.
        assert root.stat().st_ino == inode_before
        assert root.read_bytes() == bytes_before

    def test_repeat_release_returns_the_record_and_leaves_the_file(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        first = queue.release_merge_halt(esc.id, note='first')
        assert first is not None
        root = _root_file(queue, esc.id)
        inode_before = root.stat().st_ino

        again = queue.release_merge_halt(esc.id, note='second')

        assert again is not None
        assert again.halt_released_at == first.halt_released_at
        assert again.halt_release_note == 'first'
        # tmp + rename: any write, even of identical bytes, is a new inode.
        assert root.stat().st_ino == inode_before


# ---------------------------------------------------------------------------
# Structural guard: one write path (C4)
# ---------------------------------------------------------------------------

#: The EscalationQueue methods allowed to write a file through the atomic
#: writers: the mutation core, the creators' helper, the root writer itself
#: and the seq counter.
_ALLOWED_WRITERS = frozenset({'_mutate', '_write_created', '_atomic_write', '_write_seq_counter'})
#: The EscalationQueue methods allowed to take ``escalation_id_lock``.
_ALLOWED_LOCKERS = frozenset({'_mutate', '_write_created', 'make_id'})
_WRITE_HELPERS = frozenset({'_atomic_write', '_atomic_write_path'})


def _escalation_queue_methods() -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    tree = ast.parse(Path(queue_module.__file__).read_text())
    [cls] = [
        node for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == 'EscalationQueue'
    ]
    return {
        node.name: node for node in cls.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }


def _calls_self_method(fn: ast.AST, names: frozenset[str]) -> bool:
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == 'self'
        and node.func.attr in names
        for node in ast.walk(fn)
    )


def _calls_function(fn: ast.AST, name: str) -> bool:
    return any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name
        for node in ast.walk(fn)
    )


class TestOneWritePath:
    """No EscalationQueue method writes a record or takes its lock on its own.

    Behavioural tests cannot catch a NEW mutator that writes correctly but
    outside the primitives; this reads the call structure instead.
    """

    def test_only_the_primitives_and_helpers_call_the_atomic_writers(self):
        writers = {
            name for name, fn in _escalation_queue_methods().items()
            if _calls_self_method(fn, _WRITE_HELPERS)
        }
        unexpected = sorted(writers - _ALLOWED_WRITERS)
        assert not unexpected, (
            f'EscalationQueue methods writing outside _mutate/_write_created: {unexpected}. '
            'Route a single-record change through _mutate_pending or _mutate_terminal.'
        )
        assert writers == _ALLOWED_WRITERS, f'missing writer(s): {sorted(_ALLOWED_WRITERS - writers)}'

    def test_only_the_primitives_and_helpers_take_the_id_lock(self):
        lockers = {
            name for name, fn in _escalation_queue_methods().items()
            if _calls_function(fn, 'escalation_id_lock')
        }
        unexpected = sorted(lockers - _ALLOWED_LOCKERS)
        assert not unexpected, (
            f'EscalationQueue methods taking escalation_id_lock on their own: {unexpected}. '
            'Route a single-record change through _mutate_pending or _mutate_terminal.'
        )
        assert lockers == _ALLOWED_LOCKERS, f'missing locker(s): {sorted(_ALLOWED_LOCKERS - lockers)}'
