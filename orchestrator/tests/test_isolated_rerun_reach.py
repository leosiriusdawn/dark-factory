"""Tests for ``orchestrator/src/orchestrator/isolated_rerun_reach.py`` (task 13157).

The module states, from config alone, whether ``verify.py::confirm_isolated_rerun_verdict``
has any pytest run it can scope at merge_gate and main_probe. The flake report uses it
to show class 1 there as "not applicable" rather than as an alarm.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from _flake_ledger_seed import REIFY_ROOT_TEST_COMMAND

from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.flake_ledger import FlakeCallSite
from orchestrator.isolated_rerun_reach import (
    PYTEST_RERUN_CALL_SITES,
    is_root_pytest_run,
    isolation_rerun_can_scope,
    require_pytest_rerun_call_sites,
    rerun_unreachable_by_call_site,
    rerun_unreachable_reason,
)

SCP_ROOT_TEST_COMMAND = "uv run --extra dev pytest -m 'not slow' -n auto --dist loadgroup"
SC_ROOT_TEST_COMMAND = "uv run --locked --extra dev --extra web pytest -m 'not slow' --ignore=tests/e2e"
SI_ROOT_TEST_COMMAND = 'uv run pytest'
DF_MODULE_TEST_COMMAND = 'uv run --directory orchestrator pytest tests/ --tb=short -q'
# Module commands that chain a clause after their pytest run. The isolated rerun's scoper
# keeps the first pytest clause and drops the rest (verify.py::_node_id_test_config).
CHAINED_DIRECTORY_MODULE_TEST_COMMAND = (
    'uv run --directory sub pytest tests/ && uv run --directory sub ruff check'
)
CHAINED_CD_MODULE_TEST_COMMAND = 'cd sub && uv run pytest tests/ && cd .. && uv run ruff check'


class TestRerunUnreachableReason:
    @pytest.mark.parametrize(
        'root',
        [
            pytest.param(SCP_ROOT_TEST_COMMAND, id='scp'),
            pytest.param(SC_ROOT_TEST_COMMAND, id='sc'),
            pytest.param(SI_ROOT_TEST_COMMAND, id='si'),
            pytest.param('pytest', id='config-default'),
        ],
    )
    def test_a_root_pytest_run_with_no_modules_is_reachable(self, root: str) -> None:
        assert rerun_unreachable_reason(root, ()) is None

    def test_an_opaque_root_command_with_no_modules_is_unreachable_and_named(self) -> None:
        reason = rerun_unreachable_reason(REIFY_ROOT_TEST_COMMAND, ())
        assert reason, reason
        assert REIFY_ROOT_TEST_COMMAND in reason, reason

    @pytest.mark.parametrize(
        'root',
        [
            pytest.param(None, id='no-root-command'),
            pytest.param('cd sub && pytest -q', id='not-from-the-worktree-root'),
        ],
    )
    def test_a_root_command_that_is_not_one_root_pytest_run_is_unreachable(
        self, root: str | None,
    ) -> None:
        assert rerun_unreachable_reason(root, ())

    def test_a_registered_pytest_module_is_reachable_whatever_the_root_command(self) -> None:
        # verify.py::_rerun_groups never consults the root command once modules exist.
        assert rerun_unreachable_reason(REIFY_ROOT_TEST_COMMAND, (DF_MODULE_TEST_COMMAND,)) is None

    def test_registered_modules_with_no_pytest_run_are_unreachable_whatever_the_root(self) -> None:
        assert rerun_unreachable_reason(SI_ROOT_TEST_COMMAND, ('cargo nextest run --workspace', None))

    @pytest.mark.defect('review:13157:5aa87175b486')
    @pytest.mark.parametrize(
        'cmd',
        [
            pytest.param(CHAINED_DIRECTORY_MODULE_TEST_COMMAND, id='directory-then-ruff'),
            pytest.param(CHAINED_CD_MODULE_TEST_COMMAND, id='cd-then-ruff'),
        ],
    )
    def test_a_module_whose_pytest_clause_the_rerun_scopes_is_reachable_even_when_chained(
        self, cmd: str,
    ) -> None:
        # The rerun scopes the first pytest clause into a serial run and sheds the rest,
        # so the module is reachable however many clauses follow it.
        assert rerun_unreachable_reason(REIFY_ROOT_TEST_COMMAND, (cmd,)) is None

    @pytest.mark.parametrize(
        'cmd',
        [
            'cargo nextest run',
            'cargo nextest run --workspace',
            'python -m pytest tests/',
            'uv run python -m pytest tests/',
            'make test',
            'npx vitest run',
            './run_all.sh',
        ],
    )
    def test_a_module_the_rerun_scoper_bails_out_on_stays_unreachable(self, cmd: str) -> None:
        # The scoper returns these OPAQUE or raw-retained, so the rerun would run them unscoped.
        assert rerun_unreachable_reason(SI_ROOT_TEST_COMMAND, (cmd,))


class TestIsRootPytestRun:
    def test_a_cwd_shifted_pytest_run_is_not_from_the_root(self) -> None:
        assert not is_root_pytest_run(DF_MODULE_TEST_COMMAND)

    def test_a_plain_root_pytest_run_is(self) -> None:
        assert is_root_pytest_run(SI_ROOT_TEST_COMMAND)

    @pytest.mark.parametrize('cmd', [None, '', REIFY_ROOT_TEST_COMMAND])
    def test_a_missing_or_opaque_command_is_not(self, cmd: str | None) -> None:
        assert not is_root_pytest_run(cmd)


class TestIsolationRerunCanScope:
    def test_a_cwd_shifted_pytest_module_scopes(self) -> None:
        assert isolation_rerun_can_scope(DF_MODULE_TEST_COMMAND)

    @pytest.mark.parametrize('cmd', [None, '', REIFY_ROOT_TEST_COMMAND])
    def test_a_missing_or_opaque_command_never_scopes(self, cmd: str | None) -> None:
        assert not isolation_rerun_can_scope(cmd)


class TestRequirePytestRerunCallSites:
    def test_a_policy_table_keyed_by_the_pytest_rerun_call_sites_passes(self) -> None:
        require_pytest_rerun_call_sites(
            dict.fromkeys(PYTEST_RERUN_CALL_SITES, 'policy'), owner='the policy table',
        )

    def test_a_policy_for_a_call_site_this_module_does_not_list_raises_naming_both_sets(
        self,
    ) -> None:
        drifted = {*PYTEST_RERUN_CALL_SITES, FlakeCallSite.offline_lane}

        with pytest.raises(ValueError) as excinfo:
            require_pytest_rerun_call_sites(drifted, owner='the policy table')

        message = str(excinfo.value)
        assert 'the policy table' in message, message
        assert "['main_probe', 'merge_gate', 'offline_lane']" in message, message
        assert "lists ['main_probe', 'merge_gate']" in message, message

    def test_a_policy_table_missing_a_listed_call_site_raises(self) -> None:
        with pytest.raises(ValueError, match='PYTEST_RERUN_CALL_SITES'):
            require_pytest_rerun_call_sites({FlakeCallSite.merge_gate}, owner='the policy table')


class TestRerunUnreachableByCallSite:
    def test_a_reify_shaped_config_marks_both_pytest_rerun_call_sites(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, test_command=REIFY_ROOT_TEST_COMMAND)

        mapping = rerun_unreachable_by_call_site(config)

        assert set(mapping) == {'merge_gate', 'main_probe'}, mapping
        reason = mapping['merge_gate']
        assert reason, mapping
        assert mapping == {'merge_gate': reason, 'main_probe': reason}

    def test_a_root_pytest_config_marks_nothing(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, test_command='pytest')

        assert rerun_unreachable_by_call_site(config) == {}

    def test_registered_modules_are_read_through_real_discovery(self, tmp_path: Path) -> None:
        # project_root IS tmp_path: conftest's _isolate_orch_config pins ORCH_PROJECT_ROOT
        # there (see test_flake_report.py::TestFlakeLedgerCommand._project).
        cfg = tmp_path / 'dark-factory-orchestrator.yaml'
        cfg.write_text(yaml.dump({
            'project_root': str(tmp_path), 'test_command': REIFY_ROOT_TEST_COMMAND,
        }))
        sub = tmp_path / 'sub'
        sub.mkdir()
        (sub / 'orchestrator.yaml').write_text(
            yaml.dump({'test_command': 'uv run --directory sub pytest tests/'}),
        )

        config = load_config(cfg)

        assert config.test_command == REIFY_ROOT_TEST_COMMAND
        assert set(config.module_configs_or_empty) == {'sub'}
        assert rerun_unreachable_by_call_site(config) == {}

    @pytest.mark.defect('review:13157:5aa87175b486')
    def test_a_chained_pytest_module_is_read_as_reachable_through_real_discovery(
        self, tmp_path: Path,
    ) -> None:
        # A pytest project whose module chains a lint clause still alarms exactly as today.
        # project_root IS tmp_path, as in the test above.
        cfg = tmp_path / 'dark-factory-orchestrator.yaml'
        cfg.write_text(yaml.dump({
            'project_root': str(tmp_path), 'test_command': REIFY_ROOT_TEST_COMMAND,
        }))
        sub = tmp_path / 'sub'
        sub.mkdir()
        (sub / 'orchestrator.yaml').write_text(
            yaml.dump({'test_command': CHAINED_DIRECTORY_MODULE_TEST_COMMAND}),
        )

        config = load_config(cfg)

        assert set(config.module_configs_or_empty) == {'sub'}
        assert rerun_unreachable_by_call_site(config) == {}
