"""Recording a red task verify, and linking the green after it, when git or the event history cannot answer.

The recorders are driven through their public seams: a real EventStore on tmp
sqlite, and a scripted git standing in for the TaskVerifyGit Protocol.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from orchestrator.event_store import EventStore, EventType
from orchestrator.task_verify_reds import (
    ChangedFileSplit,
    TaskVerifyRed,
    record_green_after_red,
    record_task_verify_red,
)
from orchestrator.verify_evidence import VerifySite, workflow_verify_event_data

pytestmark = pytest.mark.medium

_TASK_ID = '12333'
_BASE = 'b' * 40
_RED = 'c' * 40
_GREEN = 'd' * 40
_DIFF_FAILED = RuntimeError('git diff failed')


@dataclass
class ScriptedGit:
    """A TaskVerifyGit whose merge bases and diffs are looked up in tables; an unscripted diff fails."""

    merge_bases: Mapping[str, str | None] = field(default_factory=dict)
    diffs: Mapping[tuple[str, str], list[str]] = field(default_factory=dict)
    merge_base_calls: list[str] = field(default_factory=list)

    async def merge_base_with_main(self, ref: str) -> str | None:
        self.merge_base_calls.append(ref)
        return self.merge_bases.get(ref)

    async def get_merge_diff_files(self, base_sha: str, head_sha: str) -> tuple[list[str], Exception | None]:
        files = self.diffs.get((base_sha, head_sha))
        return ([], _DIFF_FAILED) if files is None else (files, None)


_HEALTHY_GIT = ScriptedGit(
    merge_bases={_RED: _BASE, _GREEN: _BASE},
    diffs={
        (_RED, _GREEN): ['src/app.py'],
        (_BASE, _RED): ['src/app.py'],
        (_BASE, _GREEN): ['src/app.py'],
    },
)


@dataclass(frozen=True)
class Verdict:
    category: str = 'test_failure'
    duration_secs: float = 1.5
    run_key: str | None = None
    test_units: None = None


class _UnreadableVerifyHistory(EventStore):
    """An event store whose workflow_verify read fails the way EventStore's does: logged, answered with []."""

    def fetch_events_by_type_all_runs(self, event_type: str | EventType, *, task_id: str | None = None) -> list[dict]:
        if event_type == EventType.workflow_verify:
            return []
        return super().fetch_events_by_type_all_runs(event_type, task_id=task_id)


def _store(tmp_path: Path, cls: type[EventStore] = EventStore) -> EventStore:
    return cls(tmp_path / 'runs.db', run_id='r')


def _rows(store: EventStore, event_type: EventType) -> list[dict]:
    return [row['data'] for row in store.fetch_events_by_type_all_runs(event_type, task_id=_TASK_ID)]


def _emit_red(store: EventStore, *, sha: str | None = _RED, base_sha: str | None = _BASE) -> int:
    red = TaskVerifyRed(
        attempt=1, sha=sha, base_sha=base_sha, runner='local', duration_ms=1500,
        category='test_failure', run_key=None, failing=None,
    )
    event_id = store.emit(EventType.task_verify_red, task_id=_TASK_ID, phase='verify', data=red.event_data())
    assert event_id is not None
    return event_id


def _emit_verify(store: EventStore, *, site: VerifySite, passed: bool, tip: str = _GREEN) -> int:
    data = workflow_verify_event_data(
        passed, tip_sha=tip, base_sha=_BASE, branch=f'task/{_TASK_ID}', result=None, site=site, runner='local',
    )
    event_id = store.emit(EventType.workflow_verify, task_id=_TASK_ID, phase='verify', data=data)
    assert event_id is not None
    return event_id


async def _record_red(store: EventStore, git: ScriptedGit, tmp_path: Path, *, sha: str | None) -> int | None:
    return await record_task_verify_red(
        store, git, task_id=_TASK_ID, attempt=1, verdict=Verdict(), sha=sha, runner='local',
        outcomes_db=tmp_path / 'verify_outcomes.db',
    )


async def _link(store: EventStore, git: ScriptedGit, green_event_id: int, green_sha: str | None = _GREEN) -> int | None:
    return await record_green_after_red(
        store, git, task_id=_TASK_ID, green_event_id=green_event_id, green_sha=green_sha,
    )


class TestTheRedRecord:
    @pytest.mark.asyncio
    async def test_a_head_with_no_merge_base_is_recorded_with_no_base(self, tmp_path: Path) -> None:
        store = _store(tmp_path)

        event_id = await _record_red(store, ScriptedGit(merge_bases={_RED: None}), tmp_path, sha=_RED)

        assert event_id is not None
        [data] = _rows(store, EventType.task_verify_red)
        assert (data['sha'], data['base_sha']) == (_RED, None)

    @pytest.mark.asyncio
    async def test_an_unreadable_head_is_recorded_without_asking_git_for_a_base(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        git = ScriptedGit()

        event_id = await _record_red(store, git, tmp_path, sha=None)

        assert event_id is not None
        [data] = _rows(store, EventType.task_verify_red)
        assert (data['sha'], data['base_sha']) == (None, None)
        assert git.merge_base_calls == []


class TestTheLinkWhenGitCannotAnswer:
    @pytest.mark.asyncio
    async def test_a_healthy_git_splits_the_fix(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        red_id = _emit_red(store)
        green_id = _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True)

        assert await _link(store, _HEALTHY_GIT, green_id) is not None

        [data] = _rows(store, EventType.task_verify_green_after_red)
        assert data['red_event_id'] == red_id
        assert data['changed_files'] == ChangedFileSplit((), (), ('src/app.py',)).to_dict()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('red_sha', 'red_base', 'green_sha', 'git'), [
        pytest.param(None, _BASE, _GREEN, _HEALTHY_GIT, id='red-sha-unknown'),
        pytest.param(_RED, None, _GREEN, _HEALTHY_GIT, id='red-merge-base-unknown'),
        pytest.param(_RED, _BASE, None, _HEALTHY_GIT, id='green-sha-unknown'),
        pytest.param(
            _RED, _BASE, _GREEN, ScriptedGit(merge_bases={_GREEN: None}, diffs=_HEALTHY_GIT.diffs),
            id='green-merge-base-unknown',
        ),
        pytest.param(
            _RED, _BASE, _GREEN, ScriptedGit(merge_bases=_HEALTHY_GIT.merge_bases), id='diff-fails',
        ),
    ])
    async def test_the_link_is_written_with_no_split(
        self, tmp_path: Path, red_sha: str | None, red_base: str | None, green_sha: str | None, git: ScriptedGit,
    ) -> None:
        store = _store(tmp_path)
        red_id = _emit_red(store, sha=red_sha, base_sha=red_base)
        green_id = _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True)

        assert await _link(store, git, green_id, green_sha) is not None

        [data] = _rows(store, EventType.task_verify_green_after_red)
        assert (data['red_event_id'], data['red_sha'], data['green_sha'], data['changed_files']) == (
            red_id, red_sha, green_sha, None,
        )


class TestWhichRedTheGreenFollowed:
    @pytest.mark.asyncio
    async def test_an_implement_green_between_the_red_and_this_green_links_nothing(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        _emit_red(store)
        _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True, tip=_RED)
        green_id = _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True)

        assert await _link(store, _HEALTHY_GIT, green_id) is None

        assert _rows(store, EventType.task_verify_green_after_red) == []

    @pytest.mark.asyncio
    async def test_a_pre_merge_red_between_them_is_no_green(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        red_id = _emit_red(store)
        _emit_verify(store, site=VerifySite.PRE_MERGE, passed=False, tip=_RED)
        green_id = _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True)

        assert await _link(store, _HEALTHY_GIT, green_id) is not None

        [data] = _rows(store, EventType.task_verify_green_after_red)
        assert data['red_event_id'] == red_id

    @pytest.mark.asyncio
    async def test_an_unreadable_verify_history_links_nothing(self, tmp_path: Path) -> None:
        store = _store(tmp_path, _UnreadableVerifyHistory)
        _emit_red(store)
        green_id = _emit_verify(store, site=VerifySite.IMPLEMENT, passed=True)

        assert await _link(store, _HEALTHY_GIT, green_id) is None

        assert _rows(store, EventType.task_verify_green_after_red) == []
