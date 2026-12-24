"""The ``early_start`` config group (``plans/start-on-queued-work-prd.md`` section 7, "Configuration").

Seven hot-reloadable leaves whose defaults live in the config model only, not
in ``defaults.yaml``.  Every test runs on the code defaults, so the operational
yaml cannot leak into what is asserted.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    EarlyStartConfig,
    OrchestratorConfig,
    apply_reload,
    diff_config,
    load_config,
)

pytestmark = pytest.mark.usefixtures('code_default_config')

LEAVES = {
    'enabled',
    'merge_entry_alert_secs',
    'unknown_streak_alert',
    'requeue_streak_alert',
    'settle_poll_secs',
    'refusal_streak_pause',
    'main_conflict_retry_secs',
}


def test_the_code_default():
    """One test on purpose: the code defaults of the group."""
    assert OrchestratorConfig().early_start == EarlyStartConfig(
        enabled=True,
        merge_entry_alert_secs=129600,
        unknown_streak_alert=3,
        requeue_streak_alert=3,
        settle_poll_secs=300,
        refusal_streak_pause=5,
        main_conflict_retry_secs=86400,
    )


def test_every_leaf_is_hot_reloadable():
    assert set(EarlyStartConfig.model_fields) == LEAVES
    assert {f'early_start.{leaf}' for leaf in LEAVES} <= RELOADABLE_FIELDS


def test_a_yaml_stanza_overrides_the_named_leaves_only(tmp_path: Path):
    config_file = tmp_path / 'project.yaml'
    config_file.write_text('early_start:\n  enabled: false\n  unknown_streak_alert: 7\n')

    early_start = load_config(config_file).early_start

    assert early_start == EarlyStartConfig(enabled=False, unknown_streak_alert=7)
    assert early_start.merge_entry_alert_secs == 129600


def test_a_reload_applies_to_the_live_config():
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(early_start=EarlyStartConfig(unknown_streak_alert=9))

    assert diff_config(live, fresh).restart_required == {}
    report = apply_reload(live, fresh)

    assert report['reloaded'] is True
    assert report['applied'] == {'early_start.unknown_streak_alert': {'old': 3, 'new': 9}}
    assert live.early_start.unknown_streak_alert == 9


def test_the_requeue_streak_alert_reloads():
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(early_start=EarlyStartConfig(requeue_streak_alert=5))

    assert diff_config(live, fresh).restart_required == {}
    report = apply_reload(live, fresh)

    assert report['applied'] == {'early_start.requeue_streak_alert': {'old': 3, 'new': 5}}
    assert live.early_start.requeue_streak_alert == 5


def test_the_refusal_streak_pause_reloads():
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(early_start=EarlyStartConfig(refusal_streak_pause=2))

    assert diff_config(live, fresh).restart_required == {}
    report = apply_reload(live, fresh)

    assert report['applied'] == {'early_start.refusal_streak_pause': {'old': 5, 'new': 2}}
    assert live.early_start.refusal_streak_pause == 2


def test_the_main_conflict_window_reloads():
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(early_start=EarlyStartConfig(main_conflict_retry_secs=3600))

    assert diff_config(live, fresh).restart_required == {}
    report = apply_reload(live, fresh)

    assert report['applied'] == {
        'early_start.main_conflict_retry_secs': {'old': 86400, 'new': 3600},
    }
    assert live.early_start.main_conflict_retry_secs == 3600


@pytest.mark.parametrize(
    'leaf',
    [
        'unknown_streak_alert',
        'merge_entry_alert_secs',
        'requeue_streak_alert',
        'settle_poll_secs',
        'refusal_streak_pause',
        'main_conflict_retry_secs',
    ],
)
def test_a_zero_is_refused(leaf):
    with pytest.raises(ValidationError, match=leaf):
        EarlyStartConfig.model_validate({leaf: 0})
