"""This repo's own committed ``dark-factory-orchestrator.yaml``, for tests that assert on what it declares.

The file is loaded the way a running orchestrator loads it: through ORCH_CONFIG_PATH plus
``OrchestratorConfig()``, overriding the autouse binding (conftest.py::_isolate_orch_config)
for one test.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.config import OrchestratorConfig

DARK_FACTORY_CONFIG = Path(__file__).resolve().parents[2] / 'dark-factory-orchestrator.yaml'


def load_dark_factory_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DARK_FACTORY_CONFIG))
    return OrchestratorConfig()
