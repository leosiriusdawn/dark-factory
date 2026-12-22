"""B2 (plans/review-all-s14-shared-leaves-prd.md): the recon escalation queue's readers take shared.project_layout's spelling (task 6888)."""

from __future__ import annotations

from pathlib import Path

import pytest
from shared.project_layout import RECONCILIATION_ESCALATION_QUEUE_RELPATH

from fused_memory.config.schema import FusedMemoryConfig, ReconciliationConfig


def test_schema_default_is_the_layouts_recon_queue() -> None:
    assert Path(ReconciliationConfig().escalation_queue_dir) == Path(RECONCILIATION_ESCALATION_QUEUE_RELPATH)


def test_tracked_yaml_default_is_the_layouts_recon_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    # Undo conftest.py::_isolate_fm_config's tmp_path pin so the tracked
    # config.yaml's own ${RECONCILIATION_DATA_DIR:...} default is what is read.
    monkeypatch.delenv('RECONCILIATION_DATA_DIR', raising=False)

    config = FusedMemoryConfig()

    assert config.taskmaster is not None
    assert Path(config.reconciliation.escalation_queue_dir) == Path(RECONCILIATION_ESCALATION_QUEUE_RELPATH)
