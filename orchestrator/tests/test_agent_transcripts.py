"""A remote session's transcript, where this workstation's own readers look (plans/remote-agent-workers-prd.md §5.3)."""

from __future__ import annotations

import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _agent_worker_peer import review_spec, stored_review
from shared.session.records import encode_cwd
from shared.transcript import (
    count_transcript_turns,
    resumable_progress_for_session,
    transcript_path,
)
from shared.transcript_archive import archive_task_transcripts, durable_archive_path

from orchestrator.agent_collection import CollectedAttempt, ResultRefused
from orchestrator.agent_protocol import Omission, OutputEntry, OutputKind
from orchestrator.agent_transcripts import (
    RestoredTranscript,
    restore_transcripts,
    subagent_output,
    transcript_output,
)

_SPEC = review_spec()
_SESSION, _TASK = str(_SPEC.launch.session_id), _SPEC.identity.task_id


def _turns(count: int) -> bytes:
    """A transcript with *count* assistant turns that did something."""
    turn = {'type': 'assistant', 'message': {
        'role': 'assistant', 'content': [{'type': 'tool_use', 'id': 't', 'name': 'Read', 'input': {}}]}}
    return b''.join(json.dumps(record).encode() + b'\n' for record in [{'type': 'system'}, *[turn] * count])


_MAIN, _SUBAGENT = transcript_output(_SESSION), subagent_output(_SESSION, 'agent-1.jsonl')
_FILES = {_MAIN: _turns(3), _SUBAGENT: _turns(1)}


@dataclass(frozen=True)
class _Workstation:
    root: Path

    @property
    def config_dir(self) -> Path:
        return self.root / 'config'

    @property
    def cwd(self) -> Path:
        return self.root / 'work_trees' / '42.x'

    @property
    def archive(self) -> Path:
        return self.root / 'archive'

    @property
    def projects(self) -> Path:
        return self.config_dir / 'projects'

    def collected(self, files: dict[str, bytes], **overrides: Any) -> CollectedAttempt:
        _, result = stored_review(self.root / 'results', _SPEC, files, **overrides)
        return result

    def restore(
        self, files: dict[str, bytes], *, without: tuple[str, ...] = (), **overrides: Any,
    ) -> RestoredTranscript:
        """Restore *files*, with None for the places named in *without*."""
        places: dict[str, Path | None] = {
            'config_dir': self.config_dir, 'archive_root': self.archive, **dict.fromkeys(without)}
        return restore_transcripts(self.collected(files, **overrides), cwd=self.cwd, **places)

    def held(self) -> dict[Path, bytes]:
        """Every file in the config dir and the archive."""
        return {
            path: path.read_bytes() for root in (self.config_dir, self.archive)
            for path in root.rglob('*') if path.is_file()}


@pytest.fixture
def workstation(tmp_path: Path) -> _Workstation:
    return _Workstation(tmp_path)


class TestARestoredSession:
    def test_the_readers_find_it_as_if_it_had_run_here(self, workstation: _Workstation) -> None:
        restored = workstation.restore(_FILES)

        found = transcript_path(workstation.config_dir, _SESSION)
        assert (restored.path, restored.missing) == (found, None)
        assert found == workstation.projects / encode_cwd(str(workstation.cwd)) / f'{_SESSION}.jsonl'
        assert count_transcript_turns(workstation.config_dir, _SESSION) == 3
        assert resumable_progress_for_session(workstation.config_dir, _SESSION)

    def test_its_subagents_are_beside_it_with_their_modes(self, workstation: _Workstation) -> None:
        def outputs() -> tuple[OutputEntry, ...]:
            _, result = stored_review(workstation.root / 'as-sealed', _SPEC, _FILES)
            return tuple(
                OutputEntry(**{**dict(entry), 'mode': 0o640 if entry.path == _SUBAGENT else 0o600})
                for entry in result.manifest.outputs)

        restored = workstation.restore(_FILES, outputs=outputs())

        assert restored.path is not None
        subagent = restored.path.with_suffix('') / 'subagents/agent-1.jsonl'
        assert subagent.read_bytes() == _FILES[_SUBAGENT]
        assert stat.S_IMODE(subagent.stat().st_mode) == 0o640
        assert stat.S_IMODE(restored.path.stat().st_mode) == 0o600

    def test_it_is_archived_under_its_task_once(self, workstation: _Workstation) -> None:
        workstation.restore(_FILES)

        archived = durable_archive_path(workstation.archive, _TASK, _SESSION)
        assert archived is not None and archived.read_bytes() == _FILES[_MAIN]
        assert len(list(workstation.archive.rglob('*.jsonl'))) == 2
        assert archive_task_transcripts(workstation.config_dir, _TASK, archive_root=workstation.archive) == 0

    def test_a_repeat_changes_nothing(self, workstation: _Workstation) -> None:
        first = workstation.restore(_FILES)
        held = workstation.held()

        assert workstation.restore(_FILES) == first
        assert workstation.held() == held

    def test_one_that_has_grown_here_since_is_kept(self, workstation: _Workstation) -> None:
        live = workstation.projects / 'another-lane' / f'{_SESSION}.jsonl'
        live.parent.mkdir(parents=True)
        live.write_bytes(_turns(9))

        restored = workstation.restore(_FILES)

        assert restored.path == live
        assert live.read_bytes() == _turns(9)
        assert [path.name for path in workstation.projects.iterdir()] == ['another-lane']

    def test_a_restore_that_stopped_after_the_subagents_is_completed(self, workstation: _Workstation) -> None:
        first = workstation.restore(_FILES)
        assert first.path is not None
        first.path.unlink()

        assert workstation.restore(_FILES) == first
        assert first.path.read_bytes() == _FILES[_MAIN]


class TestAPlaceThatIsNotThere:
    def test_without_an_archive_it_is_in_the_config_dir_only(self, workstation: _Workstation) -> None:
        restored = workstation.restore(_FILES, without=('archive_root',))

        assert restored.path == transcript_path(workstation.config_dir, _SESSION)
        assert sorted(workstation.held().values()) == sorted(_FILES.values())
        assert not workstation.archive.exists()

    def test_without_a_config_dir_it_is_in_the_archive_only(self, workstation: _Workstation) -> None:
        restored = workstation.restore(_FILES, without=('config_dir',))

        assert restored.missing is None
        archived = durable_archive_path(workstation.archive, _TASK, _SESSION)
        assert archived is not None and archived.read_bytes() == _FILES[_MAIN]
        assert sorted(workstation.held().values()) == sorted(_FILES.values())
        assert not workstation.config_dir.exists()

    def test_without_both_nothing_is_written_and_an_omission_is_told(self, workstation: _Workstation) -> None:
        omission = Omission(kind=OutputKind.TRANSCRIPT, reason='agent-2.jsonl: not a regular file')
        workstation.collected(_FILES, omissions=(omission,))
        before = sorted(workstation.root.rglob('*'))

        restored = workstation.restore(_FILES, without=('config_dir', 'archive_root'), omissions=(omission,))

        assert restored == RestoredTranscript(path=None, missing='agent-2.jsonl: not a regular file')
        assert sorted(workstation.root.rglob('*')) == before

    @pytest.mark.security_invariant
    def test_without_both_another_sessions_transcript_is_still_refused(self, workstation: _Workstation) -> None:
        with pytest.raises(ResultRefused):
            workstation.restore(
                {**_FILES, 'transcript/another-session.jsonl': _turns(1)}, without=('config_dir', 'archive_root'))


class TestWhatIsMissingIsTold:
    def test_a_session_without_a_transcript(self, workstation: _Workstation) -> None:
        omission = Omission(kind=OutputKind.TRANSCRIPT, reason='session left no transcript')

        restored = workstation.restore({}, omissions=(omission,))

        assert restored == RestoredTranscript(path=None, missing='session left no transcript')
        assert workstation.held() == {}

    def test_a_session_with_a_subagent_that_could_not_be_taken(self, workstation: _Workstation) -> None:
        omission = Omission(kind=OutputKind.TRANSCRIPT, reason='agent-1.jsonl: not a regular file')

        restored = workstation.restore({_MAIN: _FILES[_MAIN]}, omissions=(omission,))

        assert restored.path is not None and restored.path.read_bytes() == _FILES[_MAIN]
        assert restored.missing == 'agent-1.jsonl: not a regular file'
        assert not restored.path.with_suffix('').exists()


@pytest.mark.security_invariant
@pytest.mark.parametrize('path', [
    'transcript/another-session.jsonl', 'transcript/another-session/subagents/agent-1.jsonl',
    f'transcript/{_SESSION}/subagents/deeper/agent-1.jsonl', f'transcript/{_SESSION}/agent-1.jsonl',
    f'transcript/{_SESSION}/subagents/agent-1.sh', f'transcript/{_SESSION}/subagents/.jsonl',
], ids=['session', 'subagent-of-another', 'deeper', 'shallower', 'not-a-transcript', 'no-name'])
def test_a_transcript_that_is_not_this_sessions_is_refused_before_anything_is_written(
    workstation: _Workstation, path: str,
) -> None:
    with pytest.raises(ResultRefused):
        workstation.restore({**_FILES, path: _turns(1)})

    assert workstation.held() == {}


@pytest.mark.skipif(os.geteuid() == 0, reason='root writes anywhere')
@pytest.mark.parametrize('unwritable', ['.', 'subagents'])
def test_a_copy_that_fails_leaves_no_transcript(workstation: _Workstation, unwritable: str) -> None:
    project = workstation.projects / encode_cwd(str(workstation.cwd))
    directory = project if unwritable == '.' else project / _SESSION / 'subagents'
    directory.mkdir(parents=True)
    directory.chmod(0o500)
    try:
        with pytest.raises(OSError):
            workstation.restore(_FILES)
    finally:
        directory.chmod(0o700)

    assert list(workstation.config_dir.rglob('*.jsonl')) == []
