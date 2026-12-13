"""The overtaken-claim adjudicator's config block (plans/fused-recall-relations-and-routes-prd.md C7).

The ``overtaken_claims.*`` knobs: the per-kind write switches that ship off
(shadow), the projects one sweep covers, the judge's model, sharding and text
cap, the run cap, the file-marker re-judge interval and the alarm thresholds.
Every leaf is green-tier: the only consumer is
``fused-memory/scripts/overtaken_claims.py``, which loads config at each run
start, so an edit must never report restart_required.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from fused_memory.config.reload import RELOADABLE_FIELDS, _iter_leaves, diff_config
from fused_memory.config.schema import (
    FusedMemoryConfig,
    OvertakenClaimsConfig,
    OvertakenClaimsWrites,
)

TRACKED_CONFIG_YAML = Path(__file__).resolve().parent.parent / 'config' / 'config.yaml'


def _schema_leaves(model: type[BaseModel], prefix: str = '') -> tuple[str, ...]:
    leaves: list[str] = []
    for name, field in model.model_fields.items():
        annotation = field.annotation
        if isinstance(annotation, type) and issubclass(annotation, BaseModel):
            leaves.extend(_schema_leaves(annotation, prefix=f'{prefix}{name}.'))
        else:
            leaves.append(f'{prefix}{name}')
    return tuple(sorted(leaves))


LEAVES = _schema_leaves(OvertakenClaimsConfig)


@pytest.fixture(autouse=True)
def _pin_config_path(tmp_path, monkeypatch):
    monkeypatch.setenv('CONFIG_PATH', str(tmp_path / 'missing.yaml'))


class TestDefaults:
    def test_the_section_exists_with_its_defaults(self):
        cfg = FusedMemoryConfig().overtaken_claims
        assert cfg.writes.task_link is False
        assert cfg.writes.file_marker is False
        assert cfg.projects == []
        assert cfg.adjudicator_model == 'opus'
        assert cfg.shard_size == 40
        assert cfg.field_chars == 4000
        assert cfg.shard_failure_streak == 3
        assert cfg.max_adjudications_per_run == 200
        assert cfg.rejudge_after_days == 30
        assert cfg.unclear_share_ceiling == 0.25
        assert cfg.share_alarm_min_verdicts == 20
        assert cfg.backlog_alarm_runs == 3

    def test_is_a_bare_submodel_with_a_default_factory(self):
        field = FusedMemoryConfig.model_fields['overtaken_claims']
        assert field.annotation is OvertakenClaimsConfig
        assert field.default_factory is OvertakenClaimsConfig


class TestValidationNamesTheFieldAndValue:
    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('max_adjudications_per_run', 0),
            ('shard_size', 0),
            ('unclear_share_ceiling', 1.5),
        ],
    )
    def test_an_out_of_range_leaf_is_rejected(self, field, value):
        with pytest.raises(ValidationError) as caught:
            OvertakenClaimsConfig(**{field: value})
        message = str(caught.value)
        assert field in message
        assert f'input_value={value!r}' in message

    def test_an_unknown_key_under_writes_is_rejected(self):
        with pytest.raises(ValidationError) as caught:
            OvertakenClaimsConfig.model_validate(
                {'writes': {'task_link': False, 'graph_fact': True}},
            )
        message = str(caught.value)
        assert 'writes.graph_fact' in message
        assert 'input_value=True' in message


@pytest.fixture
def tracked_config(monkeypatch) -> FusedMemoryConfig:
    assert TRACKED_CONFIG_YAML.is_file(), TRACKED_CONFIG_YAML
    monkeypatch.setenv('CONFIG_PATH', str(TRACKED_CONFIG_YAML))
    return FusedMemoryConfig()


class TestTrackedConfigShipsInShadow:
    def test_writes_ship_off_for_both_kinds(self, tracked_config):
        assert tracked_config.overtaken_claims.writes == OvertakenClaimsWrites(
            task_link=False, file_marker=False,
        )

    def test_the_sweep_covers_some_projects(self, tracked_config):
        projects = tracked_config.overtaken_claims.projects
        assert projects
        assert len(projects) == len(set(projects))


class TestEveryLeafIsGreenTier:
    CHANGED = {
        'projects': ['dark_factory'],
        'writes.task_link': True,
        'writes.file_marker': True,
        'adjudicator_model': 'sonnet',
        'shard_size': 20,
        'field_chars': 2000,
        'shard_failure_streak': 5,
        'max_adjudications_per_run': 50,
        'rejudge_after_days': 7,
        'unclear_share_ceiling': 0.5,
        'share_alarm_min_verdicts': 10,
        'backlog_alarm_runs': 5,
    }

    def test_the_schema_declares_twelve_leaves(self):
        assert len(LEAVES) == 12, LEAVES

    def test_every_leaf_is_allowlisted(self):
        missing = {f'overtaken_claims.{leaf}' for leaf in LEAVES} - RELOADABLE_FIELDS
        assert not missing, f'unregistered overtaken_claims leaves: {sorted(missing)}'

    def test_the_reload_walker_yields_each_leaf_on_its_own(self):
        walked = {
            path for path, _ in _iter_leaves(FusedMemoryConfig())
            if path.startswith('overtaken_claims.')
        }
        assert walked == {f'overtaken_claims.{leaf}' for leaf in LEAVES}

    def test_the_changed_value_table_covers_every_leaf(self):
        assert set(self.CHANGED) == set(LEAVES)

    @pytest.mark.parametrize('leaf', LEAVES)
    def test_changed_leaf_lands_in_applied_candidates(self, leaf):
        live = FusedMemoryConfig()
        fresh = FusedMemoryConfig()
        owner_path, _, field = f'overtaken_claims.{leaf}'.rpartition('.')
        live_owner = live
        fresh_owner = fresh
        for part in owner_path.split('.'):
            live_owner = getattr(live_owner, part)
            fresh_owner = getattr(fresh_owner, part)
        old = getattr(live_owner, field)
        new_value = self.CHANGED[leaf]
        assert old != new_value
        object.__setattr__(fresh_owner, field, new_value)

        d = diff_config(live, fresh)

        path = f'overtaken_claims.{leaf}'
        assert d.applied_candidates[path] == {'old': old, 'new': new_value}
        assert path not in d.restart_required
