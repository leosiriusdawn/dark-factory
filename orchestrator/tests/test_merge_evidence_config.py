"""The ``merge_evidence`` config file: its defaults, bounds, project-YAML path, hot reload (task 11051) and where scanning is on (task 11052)."""
from __future__ import annotations

import asyncio
import shlex
from pathlib import Path

import pytest
import yaml
from _batch_state_scene import deep_scene
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import TreeAnswer, TreeScanRunner, lane_scene_config, make_lane
from _shipped_config import shipped_config
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    census_config_keys,
    load_config,
)
from orchestrator.git_ops import GitOps
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeLane

_DEFAULTS = {
    'scan': 'off',
    'scan_max_tree_cost': 0.4,
    'scan_concurrency': 4,
    'scan_queue_max': 4,
    'scan_tree_budget_secs': 600,
    'scan_member_command': None,
    'max_fresh': 12,
    'max_total': 24,
    'checkpoint_every': 50,
    'fit_rates': True,
    'rate_prior_weight': 20,
    'start_defect_rate': 0.14,
    'start_cleared_defect_rate': 0.01,
    'start_unscannable_share': 0.15,
    'start_scan_tree_cost': 0.05,
}


def _project_yaml(tmp_path: Path, merge_evidence: dict[str, object]) -> Path:
    path = tmp_path / 'orchestrator.yaml'
    path.write_text(yaml.dump({'merge_evidence': merge_evidence}))
    return path


class TestBounds:

    def test_defaults_are_the_prd_values(self) -> None:
        assert MergeEvidenceConfig().model_dump() == _DEFAULTS

    @pytest.mark.parametrize('mode', ['on', 'auto'])
    def test_scan_accepts_on_and_auto(self, mode: str) -> None:
        assert MergeEvidenceConfig.model_validate({'scan': mode}).scan == mode

    def test_scan_rejects_an_unknown_mode(self) -> None:
        with pytest.raises(ValidationError):
            MergeEvidenceConfig.model_validate({'scan': 'sometimes'})

    @pytest.mark.parametrize(('leaf', 'value'), [
        ('scan_max_tree_cost', 0.0),
        ('scan_max_tree_cost', -0.1),
        ('scan_concurrency', 0),
        ('scan_queue_max', -1),
        ('scan_tree_budget_secs', 0),
        ('scan_tree_budget_secs', -5),
        ('max_fresh', 0),
        ('max_total', 0),
        ('checkpoint_every', 0),
        ('checkpoint_every', 1001),
        ('rate_prior_weight', 0),
        ('start_defect_rate', -0.01),
        ('start_defect_rate', 1.5),
        ('start_cleared_defect_rate', 1.5),
        ('start_unscannable_share', 1.5),
        ('start_unscannable_share', -0.5),
        ('start_scan_tree_cost', 0.0),
    ])
    def test_a_leaf_outside_its_range_is_refused(self, leaf: str, value: object) -> None:
        with pytest.raises(ValidationError):
            MergeEvidenceConfig.model_validate({leaf: value})

    def test_checkpoint_every_accepts_its_bounds(self) -> None:
        assert MergeEvidenceConfig(checkpoint_every=1).checkpoint_every == 1
        assert MergeEvidenceConfig(checkpoint_every=1000).checkpoint_every == 1000

    def test_an_empty_scan_queue_is_allowed(self) -> None:
        assert MergeEvidenceConfig(scan_queue_max=0).scan_queue_max == 0


_ONE_MEMBER = 'ONLY={member} bash suite/run_all.sh'


class TestTheMemberCommand:

    @pytest.mark.parametrize('command', ['bash suite/run_all.sh', ''])
    def test_a_command_that_names_no_member_is_refused(self, command: str) -> None:
        with pytest.raises(ValidationError, match=r'\{member\}'):
            MergeEvidenceConfig(scan_member_command=command)

    def test_the_placeholder_is_replaced_by_the_members_name(self) -> None:
        evidence = MergeEvidenceConfig(scan_member_command=_ONE_MEMBER)

        assert evidence.member_command('test_a.sh') == 'ONLY=test_a.sh bash suite/run_all.sh'

    def test_a_name_with_shell_syntax_stays_one_word(self) -> None:
        command = MergeEvidenceConfig(scan_member_command='run {member}').member_command('a b; c.sh')

        assert command is not None
        assert shlex.split(command) == ['run', 'a b; c.sh']

    def test_other_braces_in_the_command_are_left_alone(self) -> None:
        evidence = MergeEvidenceConfig(scan_member_command='cd ${HOME} && { run {member}; }')

        assert evidence.member_command('test_a.sh') == 'cd ${HOME} && { run test_a.sh; }'

    def test_with_no_command_no_member_is_scanned(self) -> None:
        evidence = MergeEvidenceConfig()

        assert evidence.scans_members is False
        assert evidence.member_command('test_a.sh') is None

    def test_with_a_command_members_are_scanned(self) -> None:
        assert MergeEvidenceConfig(scan_member_command=_ONE_MEMBER).scans_members is True


class TestInProjectYaml:

    def test_the_member_command_loads_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'scan_member_command': _ONE_MEMBER})

        assert load_config(path).merge_evidence.scan_member_command == _ONE_MEMBER

    def test_project_yaml_loads_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'scan': 'auto', 'checkpoint_every': 7, 'max_fresh': 5})

        evidence = load_config(path).merge_evidence

        assert (evidence.scan, evidence.checkpoint_every, evidence.max_fresh) == ('auto', 7, 5)

    def test_every_leaf_is_a_known_census_key(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, dict(_DEFAULTS))

        assert census_config_keys(path).unknown == []

    def test_a_typo_under_merge_evidence_still_censuses(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'checkpoint_evry': 5})

        assert 'merge_evidence.checkpoint_evry' in [uk.path for uk in census_config_keys(path).unknown]


class TestHotReload:

    def test_every_leaf_is_hot(self) -> None:
        assert {f'merge_evidence.{leaf}' for leaf in _DEFAULTS} <= RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_a_reload_retunes_the_held_submodel_in_place(self) -> None:
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(merge_evidence=MergeEvidenceConfig(checkpoint_every=9))
        held = live.merge_evidence

        report = apply_reload(live, fresh)

        assert 'merge_evidence.checkpoint_every' in report['applied']
        assert 'merge_evidence.checkpoint_every' not in report['restart_required']
        assert live.merge_evidence is held
        assert held.checkpoint_every == 9


def _named_runner() -> TreeScanRunner:
    return TreeScanRunner(lambda tree, files, checks: TreeAnswer(statuses={}))


def _scanning(lane: MergeLane) -> bool:
    return lane.snapshot()['evidence']['scanning']


@pytest.mark.medium
@pytest.mark.asyncio
class TestTheOperationalSwitch:
    """dark_factory scans red batches (``scan: auto``, on until task beta1); lane scenes do not unless they ask."""

    async def test_the_shipped_yaml_scans_with_a_runner(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        evidence = shipped_config(monkeypatch).merge_evidence
        repo = seed_repo(tmp_path / 'repo', README_SEED)

        lane = make_lane(GitOps(INTAKE_GIT, repo), merge_evidence=evidence, scan_runner=_named_runner())

        assert evidence.scan == 'auto'
        assert _scanning(lane) is True

    async def test_a_lane_scene_config_pins_scan_off_over_the_operational_yaml(self, tmp_path: Path) -> None:
        assert load_config().merge_evidence.scan == 'auto'

        assert lane_scene_config(tmp_path, INTAKE_GIT).merge_evidence.scan == 'off'
        asked = lane_scene_config(tmp_path, INTAKE_GIT, merge_evidence=MergeEvidenceConfig(scan='on'))
        assert asked.merge_evidence.scan == 'on'

    @pytest.mark.parametrize(('asked', 'scans'), [
        pytest.param(None, False, id='scene_default'),
        pytest.param(MergeEvidenceConfig(scan='on'), True, id='scene_asks_for_scan_on'),
    ])
    async def test_a_restart_scene_lane_runs_with_its_config_s_scan_mode(
        self, tmp_path: Path, asked: MergeEvidenceConfig | None, scans: bool,
    ) -> None:
        scene = deep_scene(tmp_path) if asked is None else deep_scene(tmp_path, merge_evidence=asked)

        lane = scene.lane(asyncio.Queue(), run_id='first', scan_runner=_named_runner())

        assert _scanning(lane) is scans
