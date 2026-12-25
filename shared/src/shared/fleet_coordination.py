"""Where the fleet's shared state files live, how old a redeploy lease may grow, who holds it,
and which code each tier loads, so which merges make it stale.

Contract: plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md C1, C2 and C5.
Imports only the stdlib, shared.project_layout, shared.safe_io and
shared.proc_liveness, so the stdlib watchdog, scripts/drain_check.py and
df_pytest_isolation can import it.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import math
import os
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final, NamedTuple, TypeGuard

from shared.proc_liveness import pid_alive
from shared.project_layout import default_project_root
from shared.safe_io import atomic_write_text

__all__ = [
    'FLEET_DEPLOY_CLOCK',
    'FM_DEPLOY_CLOCK',
    'FM_DRAIN_MAX_WAIT_SECS',
    'FM_ON_MERGE_CLOCK',
    'FM_ON_MERGE_MIN_INTERVAL_SECS',
    'HEARTBEAT_DIR',
    'LEASE_MAX_AGE_SECS',
    'PROTECTED_FILES',
    'REDEPLOY_LEASE',
    'SUPERVISION_STATE',
    'WATCH_CLOSURE',
    'Acquired',
    'FleetFile',
    'Lease',
    'LeaseReading',
    'LeaseState',
    'Refused',
    'SweepLockNotHeld',
    'Tier',
    'acquire',
    'classify',
    'deploy_clock',
    'describe',
    'fleet_home',
    'lease_max_age_secs',
    'main',
    'read_leases',
    'release',
    'report_line',
    'resolve',
    'set_current_units',
    'sweep_held',
    'sweep_lock',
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
FM_ON_MERGE_CLOCK: Final = FleetFile(
    'data/fused-memory/last_on_merge_restart_fused_memory.json', 'FM_ON_MERGE_CLOCK', False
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
    FM_ON_MERGE_CLOCK,
    REDEPLOY_LEASE,
    *SUPERVISION_STATE.values(),
)
HEARTBEAT_DIR: Final = FleetFile('data/fleet', 'ORCH_FLEET_DIR', True)

FM_ON_MERGE_MIN_INTERVAL_SECS: Final[int] = 3600
FM_DRAIN_MAX_WAIT_SECS: Final[int] = 7200

# Derived from the source and pinned by tests/scripts/test_fleet_supervision_boundary.py::TestRow24ClosureTable.
WATCH_CLOSURE: Final[Mapping[Tier, tuple[str, ...]]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: (
        'orchestrator/src/',
        'escalation/src/',
        'shared/src/',
        'uv.lock',
        'orchestrator/pyproject.toml',
        'escalation/pyproject.toml',
        'shared/pyproject.toml',
    ),
    Tier.FUSED_MEMORY: (
        'fused-memory/src/',
        'escalation/src/',
        'orchestrator/src/',
        'shared/src/',
        'uv.lock',
        'fused-memory/pyproject.toml',
        'escalation/pyproject.toml',
        'orchestrator/pyproject.toml',
        'shared/pyproject.toml',
    ),
})

_DEPLOY_CLOCKS: Final[Mapping[Tier, FleetFile]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: FLEET_DEPLOY_CLOCK,
    Tier.FUSED_MEMORY: FM_DEPLOY_CLOCK,
})

LEASE_MAX_AGE_SECS: Final[Mapping[Tier, int]] = MappingProxyType({
    Tier.ORCHESTRATOR_FLEET: 14400,
    Tier.FUSED_MEMORY: 7800,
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


Log = Callable[[str], None]


@dataclass(frozen=True)
class Lease:
    tier: Tier
    pid: int
    started_ts: float
    current_units: tuple[str, ...]


class LeaseState(StrEnum):
    NONE = 'none'
    LIVE = 'live'
    OVERRUN = 'overrun'
    FUTURE_DATED = 'future-dated'
    UNREADABLE = 'unreadable'
    HOLDER_GONE = 'holder-gone'
    EXPIRED = 'expired'


class LeaseReading(NamedTuple):
    state: LeaseState
    lease: Lease | None
    held: bool


def sweep_lock(tier: Tier, environ: Mapping[str, str] = os.environ) -> Path:
    """The tier's sweep lock, held exclusively by a restart script for its whole life."""
    return Path(f'{resolve(REDEPLOY_LEASE, environ)}.{tier.value}.sweep.lock')


def sweep_held(tier: Tier, environ: Mapping[str, str] = os.environ, *, log: Log) -> bool:
    """Whether another open file description holds *tier*'s sweep lock; never creates the file."""
    path = sweep_lock(tier, environ)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    except OSError as exc:
        log(f'cannot probe the {tier.value} sweep lock {path}: {exc!r}; reading it as not held')
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except OSError as exc:
        log(f'cannot probe the {tier.value} sweep lock {path}: {exc!r}; reading it as not held')
        return False
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


_LEGACY_KEYS: Final = ('pid', 'started_ts', 'current_unit')


class _Slot(NamedTuple):
    lease: Lease | None
    unusable: bool
    legacy: bool


_EMPTY_SLOT: Final = _Slot(None, False, False)


@dataclass(frozen=True)
class _Body:
    """One parse of the lease file; ``raw`` is the decoded object the writers start from."""

    unreadable: bool = False
    raw: Mapping[str, object] = field(default_factory=dict)
    keyed: Mapping[Tier, _Slot] = field(default_factory=dict)
    legacy: _Slot = _EMPTY_SLOT

    def slot(self, tier: Tier) -> _Slot:
        if self.unreadable:
            return _Slot(None, True, False)
        if tier in self.keyed:
            return self.keyed[tier]
        if tier is Tier.ORCHESTRATOR_FLEET:
            return self.legacy
        return _EMPTY_SLOT


def _usable_pid(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _usable_ts(value: object) -> TypeGuard[float]:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def _keyed_entry(tier: Tier, entry: object) -> Lease | None:
    if not isinstance(entry, dict):
        return None
    pid, started_ts, units = entry.get('pid'), entry.get('started_ts'), entry.get('current_units')
    if not (_usable_pid(pid) and _usable_ts(started_ts) and isinstance(units, list)):
        return None
    if not all(isinstance(unit, str) for unit in units):
        return None
    return Lease(tier, pid, float(started_ts), tuple(units))


def _legacy_entry(raw: Mapping[str, object]) -> Lease | None:
    pid, started_ts, unit = (raw.get(key) for key in _LEGACY_KEYS)
    if not (_usable_pid(pid) and _usable_ts(started_ts) and isinstance(unit, str | None)):
        return None
    return Lease(Tier.ORCHESTRATOR_FLEET, pid, float(started_ts), (unit,) if unit else ())


def _read_body(path: Path, log: Log) -> _Body:
    try:
        text = path.read_text(encoding='utf-8')
    except FileNotFoundError:
        return _Body()
    except (OSError, UnicodeDecodeError) as exc:
        log(f'cannot read the redeploy lease {path}: {exc!r}')
        return _Body(unreadable=True)
    try:
        raw = json.loads(text)
    except ValueError as exc:
        log(f'the redeploy lease {path} is not JSON ({len(text)} bytes): {exc}')
        return _Body(unreadable=True)
    if not isinstance(raw, dict):
        log(f'the redeploy lease {path} holds a {type(raw).__name__}, not an object')
        return _Body(unreadable=True)
    tiers = raw.get('tiers', {})
    if not isinstance(tiers, dict):
        log(f'the redeploy lease {path} has a non-object "tiers" ({type(tiers).__name__})')
        return _Body(unreadable=True)
    keyed: dict[Tier, _Slot] = {}
    for tier in Tier:
        if tier.value not in tiers:
            continue
        lease = _keyed_entry(tier, tiers[tier.value])
        if lease is None:
            log(f'the redeploy lease {path} has an unusable {tier.value} entry: {tiers[tier.value]!r}')
        keyed[tier] = _Slot(lease, lease is None, False)
    legacy = _EMPTY_SLOT
    if 'pid' in raw:
        lease = _legacy_entry(raw)
        if lease is None:
            log(f'the redeploy lease {path} has an unusable legacy entry: '
                f'{ {key: raw.get(key) for key in _LEGACY_KEYS}!r}')
        legacy = _Slot(lease, lease is None, True)
    return _Body(raw=raw, keyed=MappingProxyType(keyed), legacy=legacy)


def read_leases(environ: Mapping[str, str] = os.environ, *, log: Log) -> Mapping[Tier, Lease]:
    """Every usable entry in the lease file, a legacy body read as the orchestrator-fleet entry."""
    body = _read_body(resolve(REDEPLOY_LEASE, environ), log)
    slots = {tier: body.slot(tier) for tier in Tier}
    return MappingProxyType({tier: s.lease for tier, s in slots.items() if s.lease is not None})


def _age_secs(lease: Lease, now: float) -> float:
    return now - lease.started_ts


def _judge_held(tier: Tier, lease: Lease, now: float, environ: Mapping[str, str], log: Log) -> LeaseState:
    age = _age_secs(lease, now)
    if age < 0:
        log(f'the {tier.value} lease is dated {-age:.0f}s ahead of this clock ({describe(lease, now=now)})')
        return LeaseState.FUTURE_DATED
    if age >= lease_max_age_secs(tier, environ):
        return LeaseState.OVERRUN
    return LeaseState.LIVE


def _judge_legacy(lease: Lease, now: float, environ: Mapping[str, str], log: Log) -> LeaseReading:
    if not pid_alive(lease.pid):
        return LeaseReading(LeaseState.HOLDER_GONE, lease, False)
    state = _judge_held(lease.tier, lease, now, environ, log)
    if state is LeaseState.OVERRUN:
        return LeaseReading(LeaseState.EXPIRED, lease, False)
    return LeaseReading(state, lease, state is LeaseState.LIVE)


def classify(
    tier: Tier, *, now: float, environ: Mapping[str, str] = os.environ, log: Log = _log.warning
) -> LeaseReading:
    """The tier's lease state; ``held`` (in flight) is true iff its sweep lock is held (C2 L2)."""
    held = sweep_held(tier, environ, log=log)
    slot = _read_body(resolve(REDEPLOY_LEASE, environ), log).slot(tier)
    if slot.unusable:
        return LeaseReading(LeaseState.UNREADABLE, None, held)
    if slot.lease is None:
        return LeaseReading(LeaseState.LIVE if held else LeaseState.NONE, None, held)
    if held:
        return LeaseReading(_judge_held(tier, slot.lease, now, environ, log), slot.lease, True)
    if slot.legacy:
        return _judge_legacy(slot.lease, now, environ, log)
    return LeaseReading(LeaseState.HOLDER_GONE, slot.lease, False)



class SweepLockNotHeld(RuntimeError):
    """``acquire`` was called by a caller that does not hold the tier's sweep lock."""


class Acquired(NamedTuple):
    lease: Lease
    displaced: Lease | None


class Refused(NamedTuple):
    holder: Lease
    age_secs: float


@contextmanager
def _body_lock(lease_path: Path) -> Iterator[None]:
    """Exclusive for one read-modify-write of the lease body; never held across a wait."""
    lock = Path(f'{lease_path}.lock')
    lock.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _entry_json(lease: Lease) -> dict[str, object]:
    return {'pid': lease.pid, 'started_ts': lease.started_ts, 'current_units': list(lease.current_units)}


def _write_body(path: Path, tiers: Mapping[str, object], legacy_keys: Mapping[str, object]) -> None:
    if not tiers and not legacy_keys:
        path.unlink(missing_ok=True)
        return
    body = {**legacy_keys, 'schema': 1, 'tiers': dict(tiers)}
    atomic_write_text(path, json.dumps(body) + '\n', mkdir=True)


def _raw_tiers(body: _Body) -> dict[str, object]:
    tiers = body.raw.get('tiers', {})
    return dict(tiers) if isinstance(tiers, dict) else {}


def _raw_legacy_keys(body: _Body) -> dict[str, object]:
    return {key: body.raw[key] for key in _LEGACY_KEYS if key in body.raw}


def _unreadable_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def acquire(
    tier: Tier,
    *,
    pid: int,
    units: Sequence[str] = (),
    now: float,
    environ: Mapping[str, str] = os.environ,
    log: Log = _log.warning,
) -> Acquired | Refused:
    """Record *pid* as *tier*'s holder; the caller must already hold the tier's sweep lock."""
    if not sweep_held(tier, environ, log=log):
        raise SweepLockNotHeld(
            f'lease acquire --tier {tier.value}: the sweep lock {sweep_lock(tier, environ)} is not held; '
            'take it (flock) before recording the entry'
        )
    path = resolve(REDEPLOY_LEASE, environ)
    with _body_lock(path):
        body = _read_body(path, log)
        if body.unreadable:
            log(f'rewriting the unreadable redeploy lease {path} ({_unreadable_size(path)} bytes displaced)')
        tiers, legacy_keys = _raw_tiers(body), _raw_legacy_keys(body)
        slot = body.slot(tier)
        if slot.legacy and slot.lease is not None:
            reading = _judge_legacy(slot.lease, now, environ, log)
            if reading.held:
                return Refused(slot.lease, _age_secs(slot.lease, now))
        if slot.legacy:
            legacy_keys = {}
        if slot.lease is not None:
            log(f'displacing the {tier.value} lease entry its holder left behind ({describe(slot.lease, now=now)})')
        lease = Lease(tier, pid, now, tuple(units))
        tiers[tier.value] = _entry_json(lease)
        _write_body(path, tiers, legacy_keys)
    return Acquired(lease, slot.lease)


def _rewrite_own_entry(
    tier: Tier,
    pid: int,
    environ: Mapping[str, str],
    change: Callable[[Lease], Lease | None],
    *,
    when_absent: bool,
) -> bool:
    path = resolve(REDEPLOY_LEASE, environ)
    with _body_lock(path):
        body = _read_body(path, _log.warning)
        if body.unreadable:
            return False
        tiers = _raw_tiers(body)
        if tier.value not in tiers:
            return when_absent
        lease = _keyed_entry(tier, tiers[tier.value])
        if lease is None or lease.pid != pid:
            return False
        changed = change(lease)
        if changed is None:
            del tiers[tier.value]
        else:
            tiers[tier.value] = _entry_json(changed)
        _write_body(path, tiers, _raw_legacy_keys(body))
    return True


def set_current_units(
    tier: Tier, *, pid: int, units: Sequence[str], environ: Mapping[str, str] = os.environ
) -> bool:
    """Replace the holder's current_units; False, changing nothing, unless *pid* holds the entry (L5)."""
    return _rewrite_own_entry(
        tier,
        pid,
        environ,
        lambda lease: Lease(lease.tier, lease.pid, lease.started_ts, tuple(units)),
        when_absent=False,
    )


def release(tier: Tier, *, pid: int, environ: Mapping[str, str] = os.environ) -> bool:
    """Remove *pid*'s entry (and the file once no tier remains); True also when the tier has none."""
    return _rewrite_own_entry(tier, pid, environ, lambda _lease: None, when_absent=True)


def describe(lease: Lease | None, *, now: float) -> str:
    if lease is None:
        return 'holder entry not yet written'
    units = ' '.join(lease.current_units) or '-'
    return f'tier {lease.tier.value}, pid {lease.pid}, units {units}, age {_age_secs(lease, now):.0f}s'


def report_line(
    tier: Tier, *, now: float, environ: Mapping[str, str] = os.environ, log: Log = _log.warning
) -> str:
    """The one ``FLEET-LEASE:`` line for *tier*, shared by ``lease show`` and the watchdog's --report."""
    reading = classify(tier, now=now, environ=environ, log=log)
    line = f'FLEET-LEASE: {tier.value} {reading.state.value}'
    if reading.held or reading.lease is not None:
        line += f' ({describe(reading.lease, now=now)})'
    return line


_TIER_PATHS: Final[Mapping[str, Callable[[Tier], Path]]] = MappingProxyType({
    'deploy-clock': lambda tier: resolve(deploy_clock(tier)),
    'sweep-lock': sweep_lock,
})
_FIXED_PATHS: Final[Mapping[str, FleetFile]] = MappingProxyType({
    'lease': REDEPLOY_LEASE,
    'heartbeat-dir': HEARTBEAT_DIR,
})


def _stderr(line: str) -> None:
    print(line, file=sys.stderr)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='python3 -m shared.fleet_coordination')
    verbs = parser.add_subparsers(dest='verb', required=True)
    path = verbs.add_parser('path', help='print the resolved path of a fleet file')
    path.add_argument('target', choices=[*_TIER_PATHS, *_FIXED_PATHS])
    path.add_argument('--tier', type=Tier, choices=list(Tier))
    path.set_defaults(handler=_path_verb)
    lease = verbs.add_parser('lease', help='record, read and release redeploy lease entries')
    lease_verbs = lease.add_subparsers(dest='lease_verb', required=True)
    for name, handler, needs_pid in _LEASE_VERBS:
        verb = lease_verbs.add_parser(name)
        verb.add_argument('--tier', type=Tier, choices=list(Tier), required=name != 'show')
        if needs_pid:
            verb.add_argument('--pid', type=int, required=True)
        verb.set_defaults(handler=handler)
        if name == 'acquire':
            verb.add_argument('--units', nargs='*', default=[])
        if name == 'set-units':
            verb.add_argument('units', nargs='*')
    drain = verbs.add_parser('drain', help="read fused-memory's drain restart bounds")
    drain_verbs = drain.add_subparsers(dest='drain_verb', required=True)
    drain_verbs.add_parser('max-wait').set_defaults(handler=_drain_max_wait_verb)
    return parser


def _path_verb(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    if args.target in _TIER_PATHS:
        if args.tier is None:
            parser.error(f'path {args.target} requires --tier')
        print(_TIER_PATHS[args.target](args.tier))
        return 0
    if args.tier is not None:
        parser.error(f'path {args.target} takes no --tier: one file serves every tier')
    print(resolve(_FIXED_PATHS[args.target]))
    return 0


def _acquire_verb(_parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    now = time.time()
    try:
        result = acquire(args.tier, pid=args.pid, units=args.units, now=now, log=_stderr)
    except SweepLockNotHeld as exc:
        _stderr(str(exc))
        return 2
    if isinstance(result, Refused):
        _stderr(f'REFUSED: {describe(result.holder, now=now)}')
        return 75
    print(json.dumps(_entry_json(result.lease)))
    return 0


def _set_units_verb(_parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    return 0 if set_current_units(args.tier, pid=args.pid, units=args.units) else 1


def _release_verb(_parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    return 0 if release(args.tier, pid=args.pid) else 1


def _max_age_verb(_parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    print(lease_max_age_secs(args.tier))
    return 0


def _drain_max_wait_verb(_parser: argparse.ArgumentParser, _args: argparse.Namespace) -> int:
    print(FM_DRAIN_MAX_WAIT_SECS)
    return 0


def _show_verb(_parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    now = time.time()
    for tier in Tier if args.tier is None else (args.tier,):
        print(report_line(tier, now=now, log=_stderr))
    return 0


_Handler = Callable[[argparse.ArgumentParser, argparse.Namespace], int]
_LEASE_VERBS: Final[tuple[tuple[str, _Handler, bool], ...]] = (
    ('acquire', _acquire_verb, True),
    ('set-units', _set_units_verb, True),
    ('release', _release_verb, True),
    ('max-age', _max_age_verb, False),
    ('show', _show_verb, False),
)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    return args.handler(parser, args)


if __name__ == '__main__':
    sys.exit(main())
