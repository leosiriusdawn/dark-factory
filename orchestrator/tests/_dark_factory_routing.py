"""This repo's own ``dark-factory-orchestrator.yaml`` as routing tests resolve against it.

The file is loaded the way a running orchestrator loads it: through
ORCH_CONFIG_PATH plus ``OrchestratorConfig()``, overriding the autouse binding
for one test. ``SENTINEL_ROLE_DEFAULTS`` is deliberately nonsense: every role
these tests resolve has a config field, so a decision that falls back to the
role-default layer fails loudly instead of coinciding with a real value.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.routing import RoleDefaults

DARK_FACTORY_CONFIG = Path(__file__).resolve().parents[2] / 'dark-factory-orchestrator.yaml'

SENTINEL_ROLE_DEFAULTS = RoleDefaults(
    model='role-default-sentinel', effort='role-default-sentinel',
    budget_usd=-1.0, max_turns=-1,
)


def load_dark_factory_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DARK_FACTORY_CONFIG))
    return OrchestratorConfig()
