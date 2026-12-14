"""A spec-carried probe's dispatcher and host configs, the module routes it runs on, and how the host loads its side."""
from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

import pytest
import yaml

from orchestrator.config import ModuleConfig, OrchestratorConfig, load_config

# Three of the four past fidelity holes were latent on the zero-module route, so it is named.
ROUTES: Mapping[str, tuple[ModuleConfig, ...]] = MappingProxyType({
    'zero_module': (),
    'one_module': (ModuleConfig(prefix='src/a', test_command='true'),),
})


def on_every_route(value: object) -> Mapping[str, object]:
    return MappingProxyType(dict.fromkeys(ROUTES, value))


@dataclass(frozen=True)
class CarriedProbe:
    dispatcher: Mapping[str, object]
    host: Mapping[str, object]
    observe: Callable[[OrchestratorConfig], object]
    expected: Mapping[str, object]
    host_module_prefixes: tuple[str, ...] = ()


def load_host_config(root: Path, probe: CarriedProbe, monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    """The host's config as its own orchestrator loads it: its YAML, then its module discovery walk.

    A field the probe's host states loads from that YAML even where the suite pins it through an
    ``ORCH_`` env var, which would otherwise outrank the YAML.
    """
    _lift_env_pins(probe.host, monkeypatch)
    for prefix in probe.host_module_prefixes:
        module_dir = root / prefix
        module_dir.mkdir(parents=True)
        (module_dir / 'orchestrator.yaml').write_text("test_command: 'true'\n", encoding='utf-8')
    config_path = root / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump(dict(probe.host)), encoding='utf-8')
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    return load_config(config_path)


def _lift_env_pins(stated: Mapping[str, object], monkeypatch: pytest.MonkeyPatch) -> None:
    pinned_fields = {f'orch_{field}' for field in stated}
    for name in list(os.environ):
        if name.lower().split('__', 1)[0] in pinned_fields:
            monkeypatch.delenv(name)
