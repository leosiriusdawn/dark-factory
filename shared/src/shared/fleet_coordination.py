"""Where the fleet's shared state files live, and how old a redeploy lease may grow.

Contract: plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md C1.
Imports only the stdlib and shared.project_layout, so the stdlib watchdog,
scripts/drain_check.py and df_pytest_isolation can import it.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final

from shared.project_layout import default_project_root

__all__ = [
    'FLEET_DEPLOY_CLOCK',
    'FM_DEPLOY_CLOCK',
    'HEARTBEAT_DIR',
    'LEASE_MAX_AGE_SECS',
    'PROTECTED_FILES',
    'REDEPLOY_LEASE',
    'SUPERVISION_STATE',
    'FleetFile',
    'Tier',
    'deploy_clock',
    'fleet_home',
    'lease_max_age_secs',
    'main',
    'resolve',
]

_log = logging.getLogger(__name__)


class Tier(StrEnum):
    ORCHESTRATOR_FLEET = 'orchestrator-fleet'
    FUSED_MEMORY = 'fused-memory'


@dataclass(frozen=True)
class FleetFile:
    relpath: str
    env_var: str
    redirect_only: bool


FLEET_DEPLOY_CLOCK: Final = FleetFile(
    'data/orchestrator/last_redeploy_orchestrator.json', 'ORCH_FLEET_DEPLOY_CLOCK', False
)
FM_DEPLOY_CLOCK: Final = FleetFile(
    'data/fused-memory/last_redeploy_fused_memory.json', 'FM_DEPLOY_CLOCK', False
)
REDEPLOY_LEASE: Final = FleetFile(
    'data/orchestrator/fleet_redeploy_lease.json', 'ORCH_FLEET_LEASE', True
)
SUPERVISION_STATE: Final[Mapping[str, FleetFile]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET.value: FleetFile(
        'data/orchestrator/watchdog-orchestrator-fleet.json', 'ORCH_WATCHDOG_STATE', True
    ),
    Tier.FUSED_MEMORY.value: FleetFile(
        'data/fused-memory/watchdog-fused-memory.json', 'FM_WATCHDOG_STATE', True
    ),
    'dashboard': FleetFile('data/dashboard-watchdog/state.json', 'DASHBOARD_WATCHDOG_STATE', True),
})
PROTECTED_FILES: Final[tuple[FleetFile, ...]] = (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    REDEPLOY_LEASE,
    *SUPERVISION_STATE.values(),
)
HEARTBEAT_DIR: Final = FleetFile('data/fleet', 'ORCH_FLEET_DIR', True)

_DEPLOY_CLOCKS: Final[Mapping[Tier, FleetFile]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: FLEET_DEPLOY_CLOCK,
    Tier.FUSED_MEMORY: FM_DEPLOY_CLOCK,
})

LEASE_MAX_AGE_SECS: Final[Mapping[Tier, int]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: 14400,
    Tier.FUSED_MEMORY: 3600,
})
_LEASE_MAX_AGE_ENV: Final[Mapping[Tier, str]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: 'ORCH_FLEET_LEASE_MAX_AGE_SECS',
    Tier.FUSED_MEMORY: 'FM_LEASE_MAX_AGE_SECS',
})


def fleet_home() -> Path:
    """The main checkout, even from a linked worktree; raises CheckoutRootError."""
    return default_project_root()


def resolve(file: FleetFile, environ: Mapping[str, str] = os.environ) -> Path:
    """A non-empty ``file.env_var`` in *environ* verbatim, else ``fleet_home() / file.relpath``."""
    override = environ.get(file.env_var, '')
    if override:
        return Path(override)
    return fleet_home() / file.relpath


def deploy_clock(tier: Tier) -> FleetFile:
    return _DEPLOY_CLOCKS[tier]


def lease_max_age_secs(tier: Tier, environ: Mapping[str, str] = os.environ) -> int:
    """The tier's lease age bound; a non-integer or non-positive override is ignored with a WARNING."""
    default = LEASE_MAX_AGE_SECS[tier]
    env_var = _LEASE_MAX_AGE_ENV[tier]
    raw = environ.get(env_var, '')
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if value > 0:
        return value
    _log.warning(
        '%s=%r is not a positive integer; using the %s default of %d seconds',
        env_var, raw, tier.value, default,
    )
    return default


_PATH_TARGETS: Final[Mapping[str, FleetFile | None]] = MappingProxyType({
    'deploy-clock': None,
    'lease': REDEPLOY_LEASE,
    'heartbeat-dir': HEARTBEAT_DIR,
})


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='python3 -m shared.fleet_coordination')
    verbs = parser.add_subparsers(dest='verb', required=True)
    path = verbs.add_parser('path', help='print the resolved path of a fleet file')
    path.add_argument('target', choices=list(_PATH_TARGETS))
    path.add_argument('--tier', type=Tier, choices=list(Tier))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    fixed = _PATH_TARGETS[args.target]
    if fixed is None:
        if args.tier is None:
            parser.error(f'path {args.target} requires --tier')
        file = deploy_clock(args.tier)
    else:
        if args.tier is not None:
            parser.error(f'path {args.target} takes no --tier: one file serves every tier')
        file = fixed
    print(resolve(file))
    return 0


if __name__ == '__main__':
    sys.exit(main())
