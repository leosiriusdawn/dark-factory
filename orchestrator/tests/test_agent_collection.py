"""A worker's result, verified and durable on the workstation (plans/remote-agent-workers-prd.md §4, §5.3)."""

from __future__ import annotations

import dataclasses
import hashlib
import os
import stat
from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import sealed_as
from _agent_worker_peer import receive_files, review_manifest, review_spec, stored_review

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_collection import (
    ResultRefused,
    ResultStore,
    ResultUnreadable,
)
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_protocol import Omission, OutputEntry, OutputKind, SealedManifest
from orchestrator.agent_worker_profiles import profile_named

_SPEC = review_spec()
_SESSION = str(_SPEC.launch.session_id)
_VERDICT, _TRANSCRIPT = 'verdict/reviewer_comprehensive.json', f'transcript/{_SESSION}.jsonl'
_FILES = {
    _VERDICT: b'{"verdict": "PASS"}', _TRANSCRIPT: b'{}\n' * 50,
    'markup_outbox/one': b'the same', 'markup_outbox/two': b'the same', 'pytest_record/1/empty.jsonl': b'',
}


def _stored_files(root: Path) -> list[Path]:
    return [path for path in root.rglob('*') if path.is_file()]


class TestAStoredResult:
    def test_it_says_whose_it_is_and_gives_every_file_by_its_kind(self, tmp_path: Path) -> None:
        manifest = review_manifest(_SPEC, _FILES)

        _, result = stored_review(tmp_path / 'results', _SPEC, _FILES)

        assert (result.identity, result.session_id, result.manifest) == (_SPEC.identity, _SESSION, manifest)
        read = {file.entry.path: file.path.read_bytes() for kind in OutputKind for file in result.files(kind)}
        assert read == _FILES
        assert {file.entry.path for file in result.files(OutputKind.MARKUP_OUTBOX)} == {
            'markup_outbox/one', 'markup_outbox/two'}
        assert result.omission(OutputKind.VERDICT) is None

    def test_what_the_worker_could_not_capture_is_told(self, tmp_path: Path) -> None:
        omission = Omission(kind=OutputKind.VERDICT, reason='reviewer_comprehensive submitted no verdict')
        files = {_TRANSCRIPT: _FILES[_TRANSCRIPT]}

        _, result = stored_review(tmp_path / 'results', _SPEC, files, omissions=(omission,))

        assert result.omission(OutputKind.VERDICT) == omission
        assert result.files(OutputKind.VERDICT) == ()

    def test_nobody_else_may_read_it(self, tmp_path: Path) -> None:
        old = os.umask(0)
        try:
            stored_review(tmp_path / 'results', _SPEC, _FILES)
        finally:
            os.umask(old)

        root = tmp_path / 'results'
        modes = {path: stat.S_IMODE(path.stat().st_mode) for path in (root, *root.rglob('*'))}
        assert {mode for path, mode in modes.items() if path.is_dir()} == {0o700}
        assert {mode for path, mode in modes.items() if path.is_file()} == {0o600}

    @pytest.mark.parametrize('path', ['markup_outbox/..x/y', 'markup_outbox/a/b/c'])
    def test_a_path_of_the_worker_never_becomes_a_file_name(self, tmp_path: Path, path: str) -> None:
        files = {path: b'content'}
        manifest = review_manifest(_SPEC, files)
        store, record = ResultStore(tmp_path / 'results'), sealed_as(manifest, _SPEC)
        receive_files(store.accept(record, manifest), manifest, files)

        result = store.finish(record)

        stored = {file.name for file in _stored_files(result.directory)}
        assert stored == {'manifest.json', hashlib.sha256(b'content').hexdigest()}
        assert result.files(OutputKind.MARKUP_OUTBOX)[0].entry.path == path


class TestAnIncompleteTransfer:
    def test_a_result_with_a_file_missing_is_not_finished(self, tmp_path: Path) -> None:
        manifest = review_manifest(_SPEC, _FILES)
        store, record = ResultStore(tmp_path / 'results'), sealed_as(manifest, _SPEC)
        receive_files(store.accept(record, manifest), manifest, {_VERDICT: _FILES[_VERDICT]})

        with pytest.raises(ResultUnreadable, match=hashlib.sha256(_FILES[_TRANSCRIPT]).hexdigest()):
            store.finish(record)

    @pytest.mark.parametrize('restarted', [False, True])
    def test_the_files_that_arrived_are_kept_for_the_next_connection(self, tmp_path: Path, restarted: bool) -> None:
        manifest = review_manifest(_SPEC, _FILES)
        store, record = ResultStore(tmp_path / 'results'), sealed_as(manifest, _SPEC)
        receive_files(store.accept(record, manifest), manifest, {_VERDICT: _FILES[_VERDICT]})

        again = (ResultStore(tmp_path / 'results') if restarted else store).accept(record, manifest)

        assert again.missing() == {
            hashlib.sha256(_FILES[path]).hexdigest() for path in (_TRANSCRIPT, 'markup_outbox/one')}


_DAMAGES = pytest.mark.parametrize('damage', [
    lambda path: path.write_bytes(path.read_bytes()[:-1] + b'!'), lambda path: os.truncate(path, 3), Path.unlink,
], ids=['altered', 'shortened', 'missing'])


@_DAMAGES
def test_every_object_that_was_damaged_before_the_end_is_expected_again(tmp_path: Path, damage) -> None:
    manifest = review_manifest(_SPEC, _FILES)
    store, record = ResultStore(tmp_path / 'results'), sealed_as(manifest, _SPEC)
    receive_files(store.accept(record, manifest), manifest, _FILES)
    damaged = {hashlib.sha256(_FILES[path]).hexdigest() for path in (_VERDICT, _TRANSCRIPT)}
    for digest in damaged:
        [path] = tmp_path.rglob(digest)
        damage(path)

    with pytest.raises(ResultUnreadable):
        store.finish(record)
    again = store.accept(record, manifest)

    assert again.missing() == damaged
    receive_files(again, manifest, _FILES)
    assert {file.path.read_bytes() for file in store.finish(record).files(OutputKind.VERDICT)} == {_FILES[_VERDICT]}


def _verdict_about(head_sha: str) -> SealedManifest:
    return review_manifest(_SPEC, _FILES, head_sha=head_sha)


def _surplus() -> SealedManifest:
    entry = OutputEntry(kind=OutputKind.MARKUP_OUTBOX, path='markup_outbox/x', size=1, sha256='1' * 64, mode=0o600)
    return review_manifest(_SPEC, {}, outputs=(entry,))


class TestWhatIsRefused:
    def _refusal(self, root: Path, record: AttemptRecord, manifest: SealedManifest, **store: Any) -> str:
        with pytest.raises(ResultRefused) as refused:
            ResultStore(root, **store).accept(record, manifest)
        assert _stored_files(root) == []
        return str(refused.value)

    def test_another_manifest_than_the_journal_has(self, tmp_path: Path) -> None:
        manifest = review_manifest(_SPEC, _FILES)

        reason = self._refusal(tmp_path, sealed_as(manifest, _SPEC), review_manifest(_SPEC, {}))

        assert manifest.content_digest() in reason

    def test_a_kind_the_profile_does_not_return(self, tmp_path: Path) -> None:
        manifest = _surplus()

        def verdict_only(name: str):
            return dataclasses.replace(profile_named(name), outputs=frozenset({OutputKind.VERDICT}))

        assert 'markup_outbox' in self._refusal(
            tmp_path, sealed_as(manifest, _SPEC), manifest, find_profile=verdict_only)

    def test_a_kind_the_worker_does_not_account_for(self, tmp_path: Path) -> None:
        manifest = review_manifest(_SPEC, {}, covered=(OutputKind.VERDICT, OutputKind.TRANSCRIPT))

        reason = self._refusal(tmp_path, sealed_as(manifest, _SPEC), manifest)

        assert 'markup_outbox' in reason and 'pytest_record' in reason

    def test_a_verdict_about_another_commit(self, tmp_path: Path) -> None:
        manifest = _verdict_about('9' * 40)

        assert '9' * 40 in self._refusal(tmp_path, sealed_as(manifest, _SPEC), manifest)

    def test_a_profile_nobody_knows_here(self, tmp_path: Path) -> None:
        spec = review_spec(profile='writer')
        manifest = review_manifest(spec, {})

        assert 'writer' in self._refusal(tmp_path, sealed_as(manifest, spec), manifest)


def test_another_commit_costs_only_the_verdict(tmp_path: Path) -> None:
    omission = Omission(kind=OutputKind.VERDICT, reason='HEAD moved')
    files = {_TRANSCRIPT: _FILES[_TRANSCRIPT]}

    _, result = stored_review(
        tmp_path / 'results', _SPEC, files, omissions=(omission,), head_sha='9' * 40)

    assert len(result.files(OutputKind.TRANSCRIPT)) == 1


def test_a_profile_with_other_outputs_is_accepted_by_its_own_kinds(tmp_path: Path) -> None:
    spec: AgentAttemptSpec = review_spec(profile='transcript-only')
    manifest = review_manifest(spec, {}, covered=(OutputKind.TRANSCRIPT,))
    record = sealed_as(manifest, spec)
    asked: list[str] = []

    def find_profile(name: str):
        asked.append(name)
        return dataclasses.replace(profile_named('reviewer'), outputs=frozenset({OutputKind.TRANSCRIPT}))

    store = ResultStore(tmp_path / 'results', find_profile=find_profile)
    store.accept(record, manifest)

    assert store.finish(record).manifest == manifest
    assert set(asked) == {'transcript-only'}


class TestReadingItBack:
    def test_a_result_survives_a_restart(self, tmp_path: Path) -> None:
        record, result = stored_review(tmp_path / 'results', _SPEC, _FILES)

        assert ResultStore(tmp_path / 'results').load(record) == result

    @_DAMAGES
    @pytest.mark.parametrize('damaged', ['manifest.json', hashlib.sha256(_FILES[_TRANSCRIPT]).hexdigest()],
                             ids=['manifest', 'object'])
    def test_a_damaged_one_is_not_given_out_and_the_file_is_named(self, tmp_path: Path, damage, damaged: str) -> None:
        record, result = stored_review(tmp_path / 'results', _SPEC, _FILES)
        [path] = result.directory.rglob(damaged)
        damage(path)
        left = {file: file.read_bytes() for file in _stored_files(tmp_path)}

        with pytest.raises(ResultUnreadable, match=damaged):
            ResultStore(tmp_path / 'results').load(record)

        assert {file: file.read_bytes() for file in _stored_files(tmp_path)} == left

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes anywhere')
    def test_a_disk_that_takes_nothing_gives_no_result(self, tmp_path: Path) -> None:
        manifest = review_manifest(_SPEC, _FILES)
        root = tmp_path / 'results'
        root.mkdir(mode=0o500)
        try:
            with pytest.raises(OSError):
                ResultStore(root).accept(sealed_as(manifest, _SPEC), manifest)
            assert list(root.iterdir()) == []
        finally:
            root.chmod(0o700)
