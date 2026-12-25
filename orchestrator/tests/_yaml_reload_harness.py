"""A Harness whose config the real load_config() reads off an on-disk YAML.

A later edit of the returned YAML path plus ``harness.reload_config()`` is the
operator's hot-reload path. conftest.py's autouse ``ORCH_VERIFY_RUNNERS='[]'``
outranks the YAML, so the builder lifts it whenever the document declares
``verify_runners``.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml

from orchestrator.config import load_config
from orchestrator.deployed_sha import DeployedSha
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness


def yaml_reload_harness(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    config_doc: Mapping[str, Any],
    *,
    deployed_sha: DeployedSha | None = None,
) -> tuple[Harness, Path]:
    config_path = tmp_path / 'orchestrator.yaml'
    config_path.write_text(yaml.safe_dump(dict(config_doc)))
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    if 'verify_runners' in config_doc:
        monkeypatch.delenv('ORCH_VERIFY_RUNNERS', raising=False)

    harness = Harness(load_config(), deployed_sha=deployed_sha)
    harness.event_store = EventStore(tmp_path / 'events.db', 'run-test-0001')
    return harness, config_path
