"""The worker's private spool: what an attempt was, how far it got and what it left (PRD §3, §4).

Every durable fact is read back through a second store over the same root, as
another worker process would.
"""

from __future__ import annotations

import contextlib
import hashlib
import signal
import stat
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _agent_worker_peer import review_spec
from df_pytest_child_env import workspace_child_env
from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.cli_result import AgentResult, CliSubtype

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_protocol import (
    Completed,
    ExitEvidence,
    ExitProof,
    FaultCode,
    InputEntry,
    InputKind,
    InputManifest,
    OutputEntry,
    OutputKind,
    Phase,
    ProtocolViolation,
    RequestRef,
    SealedManifest,
)
from orchestrator.agent_worker_store import (
    AttemptAlreadyHeld,
    SpoolUnreadable,
    StoredAttempt,
    SupervisedElsewhere,
    WorkerStore,
    WrongPhase,
)

_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
_PLAN = b'{"steps": []}'
_INPUTS = InputManifest(entries=(
    InputEntry(kind=InputKind.PLAN, size=len(_PLAN), sha256=hashlib.sha256(_PLAN).hexdigest()),
    InputEntry(kind=InputKind.ITERATIONS, size=0, sha256=hashlib.sha256(b'').hexdigest()),
))
_LAUNCH_ORDER = (Phase.PREPARING, Phase.READY, Phase.STARTING, Phase.RUNNING)


def _spec(**overrides: Any) -> AgentAttemptSpec:
    return review_spec(**{'inputs': _INPUTS, **overrides})


def _reopened(root: Path, spec: AgentAttemptSpec) -> StoredAttempt:
    attempt = WorkerStore(root).find(RequestRef.of(spec))
    assert attempt is not None
    return attempt


def _manifest(spec: AgentAttemptSpec, **overrides: Any) -> SealedManifest:
    assert spec.pins is not None
    return SealedManifest(**{
        'request': RequestRef.of(spec), 'input_digest': spec.pins.input_digest, 'base_sha': spec.pins.base_sha,
        'head_sha': spec.pins.tip_sha,
        'outcome': Completed(result=AgentResult(
            success=True, output='done', cost_usd=0.25, subtype=CliSubtype.SUCCESS,
            unregistered_mcp_servers=frozenset({'b', 'a'}), structured_output={'z': 1, 'a': [None, 2.5]},
            cgroup_resources=AttemptResources(cgroup_capture=CgroupCapture.EXIT, cgroup_capture_reason='read', cpu_usec=9),
        )),
        'outputs': (), 'covered': (OutputKind.MARKUP_OUTBOX,), 'omissions': (),
        'exit_proof': ExitProof(evidence=ExitEvidence.DESCENDANTS_GONE, observed_at=_NOW, boot_id='boot-1'),
        **overrides,
    })


def _at(root: Path, spec: AgentAttemptSpec, phase: Phase) -> StoredAttempt:
    """*spec*'s attempt, taken to *phase* the shortest way."""
    attempt = WorkerStore(root).admit(spec)
    if phase in _LAUNCH_ORDER:
        for reached in _LAUNCH_ORDER[1:_LAUNCH_ORDER.index(phase) + 1]:
            attempt.advance(reached)
        return attempt
    digest = attempt.seal(_manifest(spec))
    if phase is Phase.ACKNOWLEDGED:
        attempt.acknowledge(digest, _NOW)
    return attempt


class TestAnAttemptIsKept:
    def test_an_unknown_request_is_none(self, tmp_path: Path) -> None:
        assert WorkerStore(tmp_path).find(RequestRef.of(_spec())) is None

    def test_an_admitted_spec_reads_back_equal(self, tmp_path: Path) -> None:
        spec = _spec()
        WorkerStore(tmp_path).admit(spec)

        kept = _reopened(tmp_path, spec)

        assert kept.request == RequestRef.of(spec)
        assert kept.spec() == spec
        assert kept.record().phase is Phase.PREPARING
        assert kept.record().spec_digest == spec.content_digest()

    def test_a_request_is_admitted_once_per_generation(self, tmp_path: Path) -> None:
        store, spec = WorkerStore(tmp_path), _spec()
        store.admit(spec)

        with pytest.raises(AttemptAlreadyHeld):
            WorkerStore(tmp_path).admit(spec)
        newer = store.admit(_spec(request_id=spec.identity.request_id, generation=2))
        newer.advance(Phase.READY)

        assert _reopened(tmp_path, spec).record().phase is Phase.PREPARING

    def test_an_admission_that_died_halfway_is_done_again(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = WorkerStore(tmp_path).admit(spec)
        (attempt.workspace_dir.parent / 'attempt.json').unlink()

        assert WorkerStore(tmp_path).find(RequestRef.of(spec)) is None
        assert WorkerStore(tmp_path).admit(spec).spec() == spec

    def test_its_inputs_are_kept_as_far_as_they_have_arrived(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = WorkerStore(tmp_path).admit(spec)
        assert attempt.input_manifest() is None
        attempt.expect_inputs(_INPUTS)

        second = _reopened(tmp_path, spec)
        assert second.input_manifest() == _INPUTS
        assert second.inputs.missing() == {_INPUTS.entries[0].sha256}
        second.inputs.add(_INPUTS.entries[0].sha256, 0, _PLAN)

        third = _reopened(tmp_path, spec)
        assert third.inputs.missing() == frozenset()
        assert third.inputs.path_of(_INPUTS.entries[0].sha256).read_bytes() == _PLAN

    def test_nobody_else_may_read_it(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = _at(tmp_path / 'root', spec, Phase.RUNNING)
        attempt.expect_inputs(_INPUTS)
        attempt.inputs.add(_INPUTS.entries[0].sha256, 0, _PLAN)
        with attempt.supervision():
            attempt.seal(_manifest(spec))

        paths = [tmp_path / 'root', *(tmp_path / 'root').rglob('*')]
        assert {stat.S_IMODE(path.stat().st_mode) for path in paths if path.is_dir()} == {0o700}
        assert {stat.S_IMODE(path.stat().st_mode) for path in paths if path.is_file()} == {0o600}

    @pytest.mark.parametrize('damage', [
        lambda record: record.write_text('{"phase": "running"'),
        lambda record: record.write_text('{"phase": "running", "sent_by": "the future"}'),
        lambda record: record.write_bytes(b''),
        lambda record: (record.unlink(), record.mkdir()),
    ], ids=['cut', 'unknown-field', 'empty', 'not-a-file'])
    def test_a_record_that_cannot_be_read_is_not_an_unknown_request(self, tmp_path: Path, damage: Any) -> None:
        spec = _spec()
        record = WorkerStore(tmp_path).admit(spec).workspace_dir.parent / 'attempt.json'
        damage(record)

        with pytest.raises(SpoolUnreadable, match='attempt.json'):
            WorkerStore(tmp_path).find(RequestRef.of(spec))

    @pytest.mark.parametrize('name', ['spec.json', 'inputs.json', 'manifest.json'])
    def test_a_document_that_changed_after_it_was_recorded_is_unreadable(self, tmp_path: Path, name: str) -> None:
        spec = _spec()
        attempt = WorkerStore(tmp_path).admit(spec)
        attempt.expect_inputs(_INPUTS)
        attempt.seal(_manifest(spec))
        document = attempt.workspace_dir.parent / name
        document.write_text(document.read_text().replace('1', '2'))

        kept = _reopened(tmp_path, spec)
        with pytest.raises(SpoolUnreadable, match=name):
            {'spec.json': kept.spec, 'inputs.json': kept.input_manifest, 'manifest.json': kept.manifest}[name]()


class TestItMovesOneWay:
    def test_a_launch_passes_every_phase_in_order(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = WorkerStore(tmp_path).admit(spec)

        for phase in _LAUNCH_ORDER[1:]:
            attempt.advance(phase)
            assert _reopened(tmp_path, spec).record().phase is phase

    @pytest.mark.parametrize(('held', 'to'), [
        *((held, to) for held in _LAUNCH_ORDER for to in _LAUNCH_ORDER
          if _LAUNCH_ORDER.index(to) != _LAUNCH_ORDER.index(held) + 1),
        (Phase.SEALED, Phase.RUNNING), (Phase.ACKNOWLEDGED, Phase.READY),
    ])
    def test_no_phase_is_skipped_or_repeated(self, tmp_path: Path, held: Phase, to: Phase) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, held)
        before = attempt.record()

        with pytest.raises(WrongPhase, match=f'{held}.*{to}'):
            attempt.advance(to)

        assert _reopened(tmp_path, spec).record() == before

    @pytest.mark.parametrize('held', _LAUNCH_ORDER)
    def test_an_attempt_may_be_sealed_wherever_its_launch_got_to(self, tmp_path: Path, held: Phase) -> None:
        spec = _spec()
        manifest = _manifest(spec)

        digest = _at(tmp_path, spec, held).seal(manifest)

        kept = _reopened(tmp_path, spec)
        assert digest == kept.record().manifest_digest == manifest.content_digest()
        assert kept.manifest() == manifest
        with pytest.raises(WrongPhase):
            kept.seal(manifest)

    def test_the_first_cancel_is_the_one_that_counts(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.RUNNING)

        _reopened(tmp_path, spec).request_cancel('the grant was revoked')
        _reopened(tmp_path, spec).request_cancel('a drain')

        assert attempt.record().cancel_reason == 'the grant was revoked'
        assert attempt.record().phase is Phase.RUNNING

    def test_a_cancel_after_the_seal_changes_nothing(self, tmp_path: Path) -> None:
        attempt = _at(tmp_path, _spec(), Phase.SEALED)
        before = attempt.record()

        attempt.request_cancel('too late')

        assert attempt.record() == before


class TestASealIsAboutItsOwnAttempt:
    @pytest.mark.parametrize('foreign', [
        {'request': RequestRef.of(_spec())}, {'input_digest': 'f' * 64}, {'base_sha': 'f' * 40},
    ], ids=lambda foreign: next(iter(foreign)))
    def test_a_manifest_that_names_something_else_is_refused(self, tmp_path: Path, foreign: dict[str, Any]) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.RUNNING)

        with pytest.raises(ValueError, match=next(iter(foreign))):
            attempt.seal(_manifest(spec, **foreign))

        assert _reopened(tmp_path, spec).record().phase is Phase.RUNNING

    @pytest.mark.parametrize('written', [None, b'short'])
    def test_an_output_that_is_not_there_whole_is_refused(self, tmp_path: Path, written: bytes | None) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.RUNNING)
        entry = OutputEntry(kind=OutputKind.VERDICT, path='verdict/r.json', size=9, sha256='1' * 64, mode=0o600)
        if written is not None:
            (attempt.outputs_dir / 'verdict').mkdir()
            (attempt.outputs_dir / 'verdict' / 'r.json').write_bytes(written)

        with pytest.raises(ValueError, match='verdict/r.json'):
            attempt.seal(_manifest(spec, outputs=(entry,), covered=(OutputKind.VERDICT,)))

        assert attempt.record().phase is Phase.RUNNING


_HOLD_SUPERVISION = '''
import sys, uuid
from pathlib import Path
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_worker_store import WorkerStore
root, request_id, generation = sys.argv[1:]
request = RequestRef(request_id=uuid.UUID(request_id), generation=int(generation))
with WorkerStore(Path(root)).find(request).supervision():
    print('held', flush=True)
    sys.stdin.read()
'''


@contextlib.contextmanager
def _supervised_by_another_process(root: Path, spec: AgentAttemptSpec) -> Iterator[subprocess.Popen[str]]:
    request = RequestRef.of(spec)
    with subprocess.Popen(
        [sys.executable, '-c', _HOLD_SUPERVISION, str(root), str(request.request_id), str(request.generation)],
        env=workspace_child_env(), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    ) as child:
        assert child.stdout is not None
        assert child.stdout.readline() == 'held\n'
        try:
            yield child
        finally:
            child.kill()


@pytest.mark.medium
class TestOneProcessSupervises:
    def test_a_second_supervisor_is_refused_until_the_first_is_dead(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.RUNNING)
        assert not attempt.is_supervised()

        with _supervised_by_another_process(tmp_path, spec) as holder:
            assert attempt.is_supervised()
            with pytest.raises(SupervisedElsewhere), attempt.supervision():
                pytest.fail('two supervisors')
            holder.send_signal(signal.SIGKILL)
            holder.wait()

        assert not attempt.is_supervised()
        with attempt.supervision():
            assert _reopened(tmp_path, spec).is_supervised()


class TestAReceiptReleasesTheCopy:
    def test_only_the_sealed_digest_is_acknowledged(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.SEALED)
        digest = attempt.record().manifest_digest
        assert digest is not None

        with pytest.raises(ProtocolViolation) as refused:
            attempt.acknowledge('f' * 64, _NOW)
        assert refused.value.code is FaultCode.MISMATCHED_IDENTITY
        assert attempt.record().phase is Phase.SEALED

        attempt.acknowledge(digest, _NOW)
        acknowledged = _reopened(tmp_path, spec).record()
        attempt.acknowledge(digest, datetime(2027, 1, 1, tzinfo=UTC))

        assert (acknowledged.phase, acknowledged.acknowledged_at) == (Phase.ACKNOWLEDGED, _NOW)
        assert attempt.record() == acknowledged

    def test_an_unsealed_attempt_has_nothing_to_acknowledge(self, tmp_path: Path) -> None:
        attempt = _at(tmp_path, _spec(), Phase.RUNNING)

        with pytest.raises(WrongPhase):
            attempt.acknowledge('f' * 64, _NOW)


class _Release:
    """What the caller drops before the store deletes; it can fail."""

    def __init__(self, *failures: Exception) -> None:
        self.calls = 0
        self._failures = list(failures)

    async def __call__(self) -> None:
        self.calls += 1
        if self._failures:
            raise self._failures.pop(0)


@pytest.mark.medium
@pytest.mark.asyncio
class TestAReap:
    @staticmethod
    def _listing(attempt: StoredAttempt) -> list[str]:
        directory = attempt.workspace_dir.parent
        return sorted(str(path.relative_to(directory)) for path in directory.rglob('*'))

    async def test_a_reap_nothing_allows_removes_nothing(self, tmp_path: Path) -> None:
        sealed, acknowledged = _spec(), _spec()
        unread = _at(tmp_path, sealed, Phase.SEALED)
        attempt = _at(tmp_path, acknowledged, Phase.ACKNOWLEDGED)
        digest = attempt.record().manifest_digest
        assert digest is not None
        with attempt.supervision():
            pass
        before, release = (self._listing(unread), self._listing(attempt)), _Release()

        with pytest.raises(WrongPhase):
            await unread.reap(str(unread.record().manifest_digest), release=release)
        with pytest.raises(ProtocolViolation) as refused:
            await attempt.reap('f' * 64, release=release)
        with _supervised_by_another_process(tmp_path, acknowledged), pytest.raises(SupervisedElsewhere):
            await attempt.reap(digest, release=release)

        assert refused.value.code is FaultCode.MISMATCHED_IDENTITY
        assert (self._listing(unread), self._listing(attempt)) == before
        assert release.calls == 0

    async def test_only_the_record_outlives_it(self, tmp_path: Path) -> None:
        spec, neighbour = _spec(), _at(tmp_path, _spec(), Phase.ACKNOWLEDGED)
        attempt = _at(tmp_path, spec, Phase.ACKNOWLEDGED)
        digest = attempt.record().manifest_digest
        assert digest is not None
        (attempt.workspace_dir / 'left').write_text('by the session')
        untouched, release = self._listing(neighbour), _Release()

        await attempt.reap(digest, release=release)
        await _reopened(tmp_path, spec).reap(digest, release=release)

        kept = _reopened(tmp_path, spec)
        assert self._listing(kept) == ['attempt.json']
        assert (kept.record().phase, kept.record().manifest_digest) == (Phase.REAPED, digest)
        assert release.calls == 1
        assert self._listing(neighbour) == untouched

    async def test_a_reap_that_failed_is_finished_by_the_next_one(self, tmp_path: Path) -> None:
        spec = _spec()
        attempt = _at(tmp_path, spec, Phase.ACKNOWLEDGED)
        digest = attempt.record().manifest_digest
        assert digest is not None
        before, release = self._listing(attempt), _Release(OSError('the worktree is busy'))

        with pytest.raises(OSError, match='busy'):
            await attempt.reap(digest, release=release)
        assert set(before) <= set(self._listing(attempt))
        assert _reopened(tmp_path, spec).record().phase is Phase.ACKNOWLEDGED
        await _reopened(tmp_path, spec).reap(digest, release=release)

        assert release.calls == 2
        assert self._listing(attempt) == ['attempt.json']
