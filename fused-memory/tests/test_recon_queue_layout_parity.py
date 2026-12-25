"""B2 (plans/review-all-s14-shared-leaves-prd.md): the recon escalation queue's readers take shared.project_layout's spelling (task 6888)."""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import pytest
from _fm_helpers import load_script_module
from shared import project_layout
from shared.project_layout import RECONCILIATION_ESCALATION_QUEUE_RELPATH

from fused_memory.config.schema import FusedMemoryConfig, ReconciliationConfig
from fused_memory.utils.target_store_preflight import TargetStoreUnpopulated


def test_schema_default_is_the_layouts_recon_queue() -> None:
    assert Path(ReconciliationConfig().escalation_queue_dir) == Path(RECONCILIATION_ESCALATION_QUEUE_RELPATH)


def test_tracked_yaml_default_is_the_layouts_recon_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    # Undo conftest.py::_isolate_fm_config's tmp_path pin so the tracked
    # config.yaml's own ${RECONCILIATION_DATA_DIR:...} default is what is read.
    monkeypatch.delenv('RECONCILIATION_DATA_DIR', raising=False)

    # The schema default already equals the constant, so this pin proves
    # nothing unless the YAML layer is really read. Witness it directly: the
    # settings source resolves CONFIG_PATH, conftest.py::_isolate_fm_config
    # pins it at the tracked file, and a missing file reads silently as {}.
    tracked_yaml = Path(__file__).resolve().parent.parent / 'config' / 'config.yaml'
    assert os.environ['CONFIG_PATH'] == str(tracked_yaml)
    assert tracked_yaml.is_file()

    config = FusedMemoryConfig()

    # The code default has no taskmaster section, so a populated one shows the
    # YAML was parsed, not just found. Removing this lets the pin below pass
    # with the YAML layer gone.
    assert config.taskmaster is not None
    assert Path(config.reconciliation.escalation_queue_dir) == Path(RECONCILIATION_ESCALATION_QUEUE_RELPATH)


_SCRIPTS = Path(__file__).resolve().parent.parent / 'scripts'
_RELOCATED_RELPATH = 'data/relocated-recon-escalations'


@pytest.fixture
def relocated_queue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """Relocate the layout's recon queue under a chdir'd ``tmp_path``; yield ``(legacy, relocated)``.

    No queue exists at either path, so a script defaulting onto the layout's
    queue refuses NAMING the relocated one, and one still spelling the literal
    names the legacy one. The live queue is never reachable from ``tmp_path``.
    """
    root = tmp_path.resolve()
    legacy = project_layout.reconciliation_escalation_queue_dir(root)
    monkeypatch.setattr(project_layout, 'RECONCILIATION_ESCALATION_QUEUE_RELPATH', _RELOCATED_RELPATH)
    monkeypatch.chdir(tmp_path)
    return legacy, project_layout.reconciliation_escalation_queue_dir(root)


@pytest.mark.parametrize('name', ['dismiss_recon_integrity_noise', 'backfill_recon_escalations'])
def test_preflighted_script_defaults_onto_the_layouts_recon_queue(
    name: str, relocated_queue: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy, relocated = relocated_queue
    script = load_script_module(_SCRIPTS / f'{name}.py')
    monkeypatch.setattr(sys, 'argv', [f'{name}.py'])

    with pytest.raises(TargetStoreUnpopulated) as refused:
        script.main()

    assert str(relocated) in str(refused.value)
    assert str(legacy) not in str(refused.value)


def test_derive_orphaned_defaults_onto_the_layouts_recon_queue(
    relocated_queue: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    legacy, relocated = relocated_queue
    script = load_script_module(_SCRIPTS / 'derive_orphaned_recon_escalations.py')
    monkeypatch.setattr(sys, 'argv', ['derive_orphaned_recon_escalations.py'])
    monkeypatch.delenv('DASHBOARD_KNOWN_PROJECT_ROOTS', raising=False)

    assert script.main() == script.EXIT_QUEUE_DIR_UNPOPULATED

    err = capsys.readouterr().err
    assert str(relocated) in err
    assert str(legacy) not in err


def test_backfill_gate_backlog_defaults_onto_the_layouts_recon_queue(
    relocated_queue: tuple[Path, Path], caplog: pytest.LogCaptureFixture
) -> None:
    script = load_script_module(_SCRIPTS / 'backfill_gate_backlog_summaries.py')
    caplog.set_level(logging.ERROR)

    assert script.main([]) == script.EXIT_BAD_QUEUE_DIR

    # Its FileNotFoundError names the UNRESOLVED Path(queue_dir).
    assert _RELOCATED_RELPATH in caplog.text
    assert 'data/reconciliation/escalations' not in caplog.text
