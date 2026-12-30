"""The harness-gate would-take observer: allowlist, full-gate record, classifier and recorder."""
from __future__ import annotations

import dataclasses
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _harness_gate_fixtures import (
    RecordingEventStore,
    commit_files,
    guard_calls,
    write_fake_guard,
    write_manifest,
)

from orchestrator.event_store import EventType
from orchestrator.merge_lane.harness_gate_would_take import (
    LIST_CAP,
    MANIFEST_PATH,
    EventSink,
    HarnessAllowlist,
    HarnessOnlyDiff,
    RedClass,
    classify_harness_delta,
    full_gate_record,
    load_allowlist,
    record_would_take,
)
from orchestrator.narrow_gate_class import ChangedPath, MergeGateResolution
from orchestrator.verify import VerifyResult

pytestmark = pytest.mark.medium

_HARNESS_GLOBS = ('tests/infra/*', 'scripts/*', 'hooks/*')


class TestHarnessAllowlist:
    def test_comments_blanks_and_whitespace_are_ignored(self) -> None:
        allowlist = HarnessAllowlist.parse('# a comment\n\n   \n  scripts/*  \n\t# indented comment\n')
        assert allowlist.include == ('scripts/*',)
        assert allowlist.exclude == ()

    def test_plain_lines_are_includes_whose_star_crosses_slashes(self) -> None:
        allowlist = HarnessAllowlist.parse('\n'.join(_HARNESS_GLOBS))
        assert allowlist.admits('tests/infra/test_x.sh')
        assert allowlist.admits('scripts/a/b.py')
        assert allowlist.admits('hooks/pre-commit')

    def test_an_exclusion_beats_any_inclusion(self) -> None:
        allowlist = HarnessAllowlist.parse('scripts/*\n!*.rs\n')
        assert not allowlist.admits('scripts/gen.rs')
        assert allowlist.admits('scripts/x.sh')

    def test_exclusion_whitespace_after_the_bang_is_stripped(self) -> None:
        allowlist = HarnessAllowlist.parse('scripts/*\n!  *.rs\n')
        assert allowlist.exclude == ('*.rs',)

    def test_a_path_matching_no_include_is_not_admitted(self) -> None:
        allowlist = HarnessAllowlist.parse('\n'.join(_HARNESS_GLOBS))
        assert not allowlist.admits('crates/reify-eval/src/lib.rs')
        assert not allowlist.admits('docs/x.md')

    def test_matching_is_case_sensitive(self) -> None:
        assert not HarnessAllowlist.parse('scripts/*').admits('Scripts/x.sh')

    def test_an_empty_or_comments_only_manifest_admits_nothing(self) -> None:
        for text in ('', '# only a comment\n\n'):
            allowlist = HarnessAllowlist.parse(text)
            assert not allowlist.admits('scripts/x.sh')
            assert not allowlist.admits('.gitignore')

    def test_a_literal_root_config_file_is_admitted(self) -> None:
        allowlist = HarnessAllowlist.parse('.gitignore\nscripts/*\n')
        assert allowlist.admits('.gitignore')
        assert not allowlist.admits('Cargo.toml')

    def test_include_and_exclude_keep_file_order(self) -> None:
        allowlist = HarnessAllowlist.parse('hooks/*\n!*.rs\nscripts/*\n!*.ts\ntests/infra/*\n')
        assert allowlist.include == ('hooks/*', 'scripts/*', 'tests/infra/*')
        assert allowlist.exclude == ('*.rs', '*.ts')

    def test_load_allowlist_reads_the_manifest_only_when_present(self, tmp_path: Path) -> None:
        assert Path('scripts/harness-lane-paths.txt') == MANIFEST_PATH
        assert load_allowlist(tmp_path) is None
        write_manifest(tmp_path, ['scripts/*', '!*.rs'])
        assert load_allowlist(tmp_path) == HarnessAllowlist(include=('scripts/*',), exclude=('*.rs',))


def _nextest_line(verdict: str, test: str, index: int = 3) -> str:
    return f'        {verdict} [   1.200s] ({index:>3}/250) reify-eval::harness_engine {test}'


_RED = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='red', category='test_failure',
)


def _red(**overrides: object) -> VerifyResult:
    return dataclasses.replace(_RED, **overrides)


def _record(verdict: VerifyResult) -> dict[str, object]:
    return full_gate_record(verdict, runner='local', duration_ms=1234)


class TestFullGateRecord:
    def test_a_passed_verdict_is_green_and_carries_runner_and_duration(self) -> None:
        verdict = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')
        record = full_gate_record(verdict, runner='laptop', duration_ms=42)
        assert record['red_class'] == 'green'
        assert record['passed'] is True
        assert record['nextest_failures'] == []
        assert record['run_all_failures'] == []
        assert record['runner'] == 'laptop'
        assert record['duration_ms'] == 42

    def test_nextest_fail_or_timeout_lines_are_skipped_class(self) -> None:
        output = '\n'.join([
            _nextest_line('FAIL', 'some::test'),
            _nextest_line('TIMEOUT', 'slow::test', 4),
            _nextest_line('PASS', 'ok::test', 5),
        ])
        record = _record(_red(test_output=output))
        assert record['red_class'] == RedClass.SKIPPED_CLASS.value
        assert record['nextest_failures'] == [
            'reify-eval::harness_engine slow::test',
            'reify-eval::harness_engine some::test',
        ]
        assert record['nextest_failure_count'] == 2
        assert record['run_all_failures'] == []

    def test_a_run_all_marker_alone_is_run_class(self) -> None:
        record = _record(_red(
            run_all_failed_members=['test_a.sh', 'test_b.sh'], failing_leg_categories=['test_failure'],
        ))
        assert record['red_class'] == 'run_class'
        assert record['run_all_failures'] == ['test_a.sh', 'test_b.sh']

    def test_a_text_failed_marker_without_a_channel_names_no_run_all_members(self) -> None:
        record = _record(_red(
            test_output='FAILED test_a.sh\n', run_all_failed_members=None, failing_leg_categories=['test_failure'],
        ))
        assert record['run_all_failures'] == []
        assert record['red_class'] == 'undetermined'

    def test_the_run_all_channel_wins_over_an_empty_output(self) -> None:
        record = _record(_red(
            test_output='', run_all_failed_members=['test_c.sh'], failing_leg_categories=['unknown_test_failure'],
        ))
        assert record['red_class'] == 'run_class'
        assert record['run_all_failures'] == ['test_c.sh']

    @pytest.mark.parametrize('overrides', [
        {'timed_out': True, 'failing_leg_categories': ['test_failure']},
        {'failing_leg_categories': ['test_failure', 'lint_error'], 'lint_output': 'clippy: error'},
        {'failing_leg_categories': ['infra_kill']},
        {'failing_leg_categories': None},
        {'failing_leg_categories': []},
    ], ids=['timed_out', 'lint_leg_too', 'infra_leg', 'legs_unrecorded', 'no_failing_leg'])
    def test_run_all_members_beside_an_unfinished_or_non_test_red_are_undetermined(
        self, overrides: dict[str, object],
    ) -> None:
        record = _record(_red(run_all_failed_members=['test_a.sh'], **overrides))
        assert record['red_class'] == 'undetermined'
        assert record['run_all_failures'] == ['test_a.sh']

    def test_nextest_failures_beside_run_all_members_are_skipped_class(self) -> None:
        record = _record(_red(test_output=_nextest_line('FAIL', 'some::test'), run_all_failed_members=['test_a.sh']))
        assert record['red_class'] == 'skipped_class'
        assert record['run_all_failures'] == ['test_a.sh']

    def test_a_red_naming_no_failure_is_undetermined(self) -> None:
        reds = [
            _red(lint_output='clippy: error', category='lint_failure'),
            _red(timed_out=True, category='timeout'),
            _red(run_all_failed_members=[]),
        ]
        for verdict in reds:
            record = _record(verdict)
            assert record['red_class'] == 'undetermined'
            assert record['nextest_failures'] == []
            assert record['run_all_failures'] == []

    def test_verdict_facts_are_copied_verbatim(self) -> None:
        verdict = _red(
            category='test_failure', timed_out=True, test_leg_failed=True,
            archive_log_paths=['/archive/a.log'], failing_leg_categories=['test'],
        )
        record = _record(verdict)
        assert record['category'] == 'test_failure'
        assert record['timed_out'] is True
        assert record['test_leg_failed'] is True
        assert record['archive_log_paths'] == ['/archive/a.log']
        assert record['failing_leg_categories'] == ['test']
        assert record['breadth'] == 'whole_tree'
        assert _record(_red())['failing_leg_categories'] is None

    def test_nextest_failures_are_capped_while_the_count_is_true(self) -> None:
        total = LIST_CAP + 5
        output = '\n'.join(_nextest_line('FAIL', f't{n:04d}::test', n) for n in range(total))
        record = _record(_red(test_output=output))
        failures = record['nextest_failures']
        assert isinstance(failures, list)
        assert len(failures) == LIST_CAP
        assert record['nextest_failure_count'] == total

    def test_the_record_is_json_native(self) -> None:
        record = _record(_red(test_output=_nextest_line('FAIL', 'some::test'), failing_leg_categories=['test']))
        assert json.loads(json.dumps(record)) == record
        assert type(record['red_class']) is str


_ALLOWLIST = HarnessAllowlist(include=_HARNESS_GLOBS, exclude=('*.rs',))
_LOGGER = 'orchestrator.merge_lane.harness_gate_would_take'
_GUARD_LISTED = ('scripts/verify.sh', 'tests/infra/run_all.sh')


def _added(*paths: str) -> tuple[ChangedPath, ...]:
    return tuple(ChangedPath(path, 'A', '000000', '100644') for path in paths)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING and r.name == _LOGGER]


def _on_disk(root: Path, delta: tuple[ChangedPath, ...]) -> tuple[ChangedPath, ...]:
    for change in delta:
        target = root / change.path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text('x\n', encoding='utf-8')
    return delta


@pytest.mark.asyncio
class TestClassifyHarnessDelta:
    @pytest.fixture
    def log(self, tmp_path: Path) -> Path:
        return tmp_path.parent / f'{tmp_path.name}-guard-calls.log'

    @pytest.fixture
    def root(self, tmp_path: Path, log: Path) -> Path:
        write_fake_guard(tmp_path, listed=_GUARD_LISTED, log_path=log)
        return tmp_path

    async def test_a_harness_only_delta_records_the_literal_5256_answer(self, root: Path, log: Path) -> None:
        delta = _on_disk(root, _added('tests/infra/test_new.sh', 'scripts/helper.py', 'hooks/pre-commit'))
        diff = await classify_harness_delta(root, delta, _ALLOWLIST)
        assert isinstance(diff, HarnessOnlyDiff)
        assert guard_calls(log) == ['--list', 'requires-full-gate hooks/pre-commit scripts/helper.py tests/infra/test_new.sh']
        assert diff.changed_paths == ('hooks/pre-commit', 'scripts/helper.py', 'tests/infra/test_new.sh')
        assert diff.guard_requires_full_gate is True
        assert diff.guard_match == 'tests/infra/test_new.sh'
        data = diff.event_data()
        assert json.loads(json.dumps(data)) == data
        assert data == {
            'manifest': str(MANIFEST_PATH),
            'include': list(_HARNESS_GLOBS),
            'exclude': ['*.rs'],
            'changed_paths': ['hooks/pre-commit', 'scripts/helper.py', 'tests/infra/test_new.sh'],
            'changed_count': 3,
            'guard_requires_full_gate': True,
            'guard_match': 'tests/infra/test_new.sh',
        }

    async def test_a_delta_outside_5256_reads_guard_no(self, root: Path) -> None:
        delta = _on_disk(root, _added('scripts/helper.py', 'hooks/pre-commit'))
        diff = await classify_harness_delta(root, delta, _ALLOWLIST)
        assert diff is not None
        assert diff.guard_requires_full_gate is False
        assert diff.guard_match == ''

    @pytest.mark.parametrize('listed_path', _GUARD_LISTED)
    async def test_a_path_the_guard_lists_is_not_harness_only(self, root: Path, listed_path: str) -> None:
        delta = _on_disk(root, _added('scripts/helper.py', listed_path))
        assert await classify_harness_delta(root, delta, _ALLOWLIST) is None

    @pytest.mark.parametrize('path', ['crates/x/src/lib.rs', 'scripts/gen.rs'])
    async def test_a_path_the_allowlist_refuses_forks_no_guard(self, root: Path, log: Path, path: str) -> None:
        delta = _on_disk(root, _added('scripts/helper.py', path))
        assert await classify_harness_delta(root, delta, _ALLOWLIST) is None
        assert guard_calls(log) == []

    @pytest.mark.parametrize('change', [
        ChangedPath('scripts/old.sh', 'D', '100644', '000000'),
        ChangedPath('scripts/helper.py', 'M', '100644', '100755'),
        ChangedPath('scripts/absent.sh', 'M', '100644', '100644'),
    ])
    async def test_a_deletion_mode_change_or_missing_file_forks_no_guard(
        self, root: Path, log: Path, change: ChangedPath,
    ) -> None:
        (root / 'scripts' / 'helper.py').write_text('x\n', encoding='utf-8')
        assert await classify_harness_delta(root, (change,), _ALLOWLIST) is None
        assert guard_calls(log) == []

    async def test_an_empty_delta_is_not_harness_only(self, root: Path, log: Path) -> None:
        assert await classify_harness_delta(root, (), _ALLOWLIST) is None
        assert guard_calls(log) == []

    async def test_a_missing_guard_fails_closed_quietly(self, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
        delta = _on_disk(tmp_path, _added('scripts/helper.py'))
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert await classify_harness_delta(tmp_path, delta, _ALLOWLIST) is None
        assert _warnings(caplog) == []

    async def test_a_failing_list_fails_closed_and_warns(
        self, tmp_path: Path, log: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        write_fake_guard(tmp_path, listed=_GUARD_LISTED, log_path=log, list_rc=1)
        delta = _on_disk(tmp_path, _added('scripts/helper.py'))
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert await classify_harness_delta(tmp_path, delta, _ALLOWLIST) is None
        assert guard_calls(log) == ['--list']
        [warning] = _warnings(caplog)
        assert 'returncode=1' in warning and 'timed_out=False' in warning and str(tmp_path) in warning

    @pytest.mark.timing(reason='the guard --list timeout fail-closed path')
    async def test_a_list_past_its_timeout_fails_closed_and_warns(
        self, tmp_path: Path, log: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        write_fake_guard(tmp_path, listed=_GUARD_LISTED, log_path=log, list_sleep_secs=5)
        delta = _on_disk(tmp_path, _added('scripts/helper.py'))
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert await classify_harness_delta(tmp_path, delta, _ALLOWLIST, guard_timeout_secs=0.5) is None
        [warning] = _warnings(caplog)
        assert 'timed_out=True' in warning

    async def test_a_guard_that_cannot_be_executed_fails_closed_and_warns(
        self, tmp_path: Path, log: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        write_fake_guard(tmp_path, listed=_GUARD_LISTED, log_path=log).chmod(0o644)
        delta = _on_disk(tmp_path, _added('scripts/helper.py'))
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert await classify_harness_delta(tmp_path, delta, _ALLOWLIST) is None
        [warning] = _warnings(caplog)
        assert '--list' in warning

    async def test_an_unreadable_literal_answer_is_recorded_as_none(self, tmp_path: Path, log: Path) -> None:
        write_fake_guard(tmp_path, listed=_GUARD_LISTED, log_path=log, rfg_rc=2)
        delta = _on_disk(tmp_path, _added('scripts/helper.py'))
        diff = await classify_harness_delta(tmp_path, delta, _ALLOWLIST)
        assert diff is not None
        assert diff.guard_requires_full_gate is None
        assert diff.guard_match == ''


class _RaisingEventStore:
    def emit(self, event_type: EventType, **_kw: Any) -> int | None:
        raise RuntimeError('event store down')


_HARNESS_CHANGE = {'tests/infra/test_new.sh': 'echo new\n', 'scripts/helper.py': 'print(1)\n'}
_NEXTEST_RED = _red(test_output=_nextest_line('FAIL', 'some::test'))
_GREEN = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


class _Repo:
    """A real repo whose base commit carries the guard (and the manifest unless told not to)."""

    def __init__(self, tmp_path: Path, *, manifest: bool = True) -> None:
        self.repo = seed_repo(tmp_path / 'repo')
        self.log = tmp_path / 'guard-calls.log'
        if manifest:
            write_manifest(self.repo, [*_HARNESS_GLOBS, '!*.rs'])
        write_fake_guard(self.repo, listed=_GUARD_LISTED, log_path=self.log)
        self.base_sha = commit_files(self.repo, {})

    def change(self, files: dict[str, str]) -> str:
        return commit_files(self.repo, files)


async def _record_on(
    store: EventSink | None, scene: _Repo, merge_sha: str, verdict: VerifyResult, *, base_sha: str | None = None,
) -> None:
    await record_would_take(
        store,
        task_id='5417',
        merge_wt=scene.repo,
        base_sha=scene.base_sha if base_sha is None else base_sha,
        merge_sha=merge_sha,
        verdict=verdict,
        runner='local',
        duration_ms=99,
    )


@pytest.mark.asyncio
class TestRecordWouldTake:
    async def test_a_harness_only_red_records_one_row(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, _NEXTEST_RED)
        assert len(store.events) == 1
        event_type, task_id, role, raw = store.events[0]
        assert event_type == EventType.merge_gate_would_take
        assert (task_id, role) == ('5417', 'merge')
        data = json.loads(json.dumps(raw))
        assert set(data) == {'would_take', 'base_sha', 'merge_sha', 'measured_at', 'classifier', 'full_gate'}
        assert data['would_take'] == 'harness_gate'
        assert (data['base_sha'], data['merge_sha']) == (scene.base_sha, merge_sha)
        assert data['classifier']['changed_paths'] == sorted(_HARNESS_CHANGE)
        assert data['full_gate'] == full_gate_record(_NEXTEST_RED, runner='local', duration_ms=99)
        assert data['full_gate']['red_class'] == 'skipped_class'
        datetime.fromisoformat(data['measured_at'])

    async def test_no_manifest_records_nothing(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path, manifest=False)
        merge_sha = scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, _NEXTEST_RED)
        assert store.events == []
        assert guard_calls(scene.log) == []

    @pytest.mark.parametrize('verdict', [
        dataclasses.replace(_NEXTEST_RED, narrow_gate=MergeGateResolution.DOCS),
        dataclasses.replace(_NEXTEST_RED, trivial=True),
    ], ids=['narrow', 'trivial'])
    async def test_a_verdict_that_ran_no_suite_records_nothing(self, tmp_path: Path, verdict: VerifyResult) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, verdict)
        assert store.events == []
        assert guard_calls(scene.log) == []

    async def test_a_worktree_not_at_merge_sha_records_nothing(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, scene.base_sha, _NEXTEST_RED)
        assert store.events == []
        assert guard_calls(scene.log) == []

    async def test_a_source_change_records_nothing(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change({**_HARNESS_CHANGE, 'crates/x/src/lib.rs': 'fn main() {}\n'})
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, _NEXTEST_RED)
        assert store.events == []
        assert guard_calls(scene.log) == []

    async def test_no_event_store_returns_quietly(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        await _record_on(None, scene, merge_sha, _NEXTEST_RED)
        assert guard_calls(scene.log) == []

    async def test_a_failing_emit_is_logged_not_raised(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await _record_on(_RaisingEventStore(), scene, merge_sha, _NEXTEST_RED)
        assert any(record.levelno == logging.WARNING and record.exc_info for record in caplog.records)

    async def test_an_unknown_base_records_nothing(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, _NEXTEST_RED, base_sha='0' * 40)
        assert store.events == []

    async def test_a_passed_verdict_records_green(self, tmp_path: Path) -> None:
        scene = _Repo(tmp_path)
        merge_sha = scene.change(_HARNESS_CHANGE)
        store = RecordingEventStore()
        await _record_on(store, scene, merge_sha, _GREEN)
        assert len(store.events) == 1
        full_gate = store.events[0][3]['full_gate']
        assert full_gate['passed'] is True
        assert full_gate['red_class'] == 'green'
