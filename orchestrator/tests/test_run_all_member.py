"""``orchestrator.run_all_member.run_member_alone``: one run-all member run alone on a real tree."""

from __future__ import annotations

import asyncio
import shlex
from pathlib import Path

import pytest
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _run_all_suite import MEMBER_COMMAND, failing_on, suite_files
from _verify_leg_scripts import orchestrator_config

from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.run_all_member import MemberAloneRun, run_member_alone
from orchestrator.verify_event_channel import MemberOutcome

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
    pytest.mark.usefixtures('code_default_config'),
]

BOOM = 'test_boom.sh'
_DISK_FULL = "echo 'OSError: [Errno 28] No space left on device' >&2; exit 1\n"


def _tree(tmp_path: Path, members: dict[str, str]) -> Path:
    tree = tmp_path / 'tree'
    for relpath, text in suite_files(members).items():
        path = tree / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')
    return tree


def _run(
    tree: Path, member: str = BOOM, *, command: str | None = MEMBER_COMMAND, verify_env: dict[str, str] | None = None,
) -> MemberAloneRun:
    config = orchestrator_config(tree, verify_env, merge_evidence=MergeEvidenceConfig(scan_member_command=command))
    return asyncio.run(run_member_alone(tree, config, member))


class TestAVerdict:

    def test_a_clean_member_passes(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path, {BOOM: failing_on('bad.txt')}))

        assert run.outcome is MemberOutcome.PASSED
        assert run.verify is not None and run.verify.passed

    def test_a_failing_member_fails_with_its_category_and_a_report(self, tmp_path: Path) -> None:
        tree = _tree(tmp_path, {BOOM: failing_on('bad.txt'), 'test_other.sh': 'exit 0\n'})
        (tree / 'bad.txt').write_text('red\n', encoding='utf-8')

        run = _run(tree)

        assert run.outcome is MemberOutcome.FAILED
        assert run.verify is not None
        assert run.verify.category
        assert 'bad.txt is in this tree' in run.verify.failure_report()

    def test_a_member_the_tree_does_not_hold_is_absent(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path, {'test_other.sh': 'exit 1\n'}))

        assert run.outcome is MemberOutcome.ABSENT


class TestTheRun:

    def test_only_the_named_member_runs(self, tmp_path: Path) -> None:
        log = tmp_path / 'ran.log'
        note = f'basename "$0" >> {shlex.quote(str(log))}\n'

        _run(_tree(tmp_path, {BOOM: note, 'test_a.sh': note, 'test_z.sh': note}))

        assert log.read_text(encoding='utf-8').split() == [BOOM]

    def test_the_member_sees_the_merge_role_and_the_projects_verify_env(self, tmp_path: Path) -> None:
        log = tmp_path / 'env.log'
        script = f'echo "$DF_VERIFY_ROLE $SUITE_FLAVOUR" > {shlex.quote(str(log))}\n'

        _run(_tree(tmp_path, {BOOM: script}), verify_env={'SUITE_FLAVOUR': 'plain'})

        assert log.read_text(encoding='utf-8').split() == ['merge', 'plain']


class TestNoVerdict:

    def test_a_project_with_no_member_command_runs_nothing(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path, {BOOM: 'exit 0\n'}), command=None)

        assert run == MemberAloneRun(outcome=MemberOutcome.NO_VERDICT, verify=None)

    def test_a_tree_without_the_suite_says_nothing(self, tmp_path: Path) -> None:
        tree = tmp_path / 'tree'
        tree.mkdir()

        assert _run(tree).outcome is MemberOutcome.NO_VERDICT

    @pytest.mark.parametrize('script', [
        pytest.param('exit 124\n', id='killed_at_its_budget'),
        pytest.param(_DISK_FULL, id='disk_full'),
    ])
    def test_a_member_that_did_not_finish_says_nothing(self, tmp_path: Path, script: str) -> None:
        assert _run(_tree(tmp_path, {BOOM: script})).outcome is MemberOutcome.NO_VERDICT

    @pytest.mark.parametrize(('script', 'command'), [
        pytest.param('exit 0\n', f'{MEMBER_COMMAND}; exit 1', id='passing_record_red_exit'),
        pytest.param('exit 1\n', f'{MEMBER_COMMAND}; exit 0', id='failing_record_green_exit'),
        pytest.param(None, f'{MEMBER_COMMAND}; exit 1', id='absent_member_red_exit'),
    ])
    def test_a_record_the_exit_contradicts_says_nothing(
        self, tmp_path: Path, script: str | None, command: str,
    ) -> None:
        tree = _tree(tmp_path, {} if script is None else {BOOM: script})

        assert _run(tree, command=command).outcome is MemberOutcome.NO_VERDICT
