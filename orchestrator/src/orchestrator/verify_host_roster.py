"""Which verify hosts a config reload admits, undrains, retires, retunes or refuses.

The planner of plans/verify-host-roster-and-rented-trial-prd.md §6.3.  A host's
identity fields are baked into its RemoteRunner at admit, so changing one needs a
restart; its live fields change on a running host.  Pure: the reconcile in
harness.py::Harness.reload_config applies the plan to the task-side pool and the
merge lane.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal, TypeGuard

from orchestrator.config import VerifyRunnerConfig

IDENTITY_FIELDS: frozenset[str] = frozenset({
    'name',
    'ssh_host',
    'git_remote',
    'config_path',
    'df_checkout_path',
    'gate_checkouts_path',
    'watchdog_heartbeat_timeout_secs',
    'project_checkout_path',
    'min_free_disk_gib',
})
LIVE_FIELDS: frozenset[str] = frozenset({'enabled', 'task_slots'})

HostAction = Literal['admit', 'undrain', 'retire', 'retune', 'refused', 'unchanged']
HostDisposition = Literal['applied', 'restart_required', 'refused']

_DISPOSITIONS: dict[HostAction, HostDisposition] = {
    'admit': 'applied',
    'undrain': 'applied',
    'retire': 'applied',
    'retune': 'applied',
    'refused': 'restart_required',
}

_NO_GATE = (
    'no deployed sha, so this orchestrator has no gate checkout to push to the host; '
    'restart to admit it'
)
_STILL_DRAINING = (
    'still draining under its old identity; reload again once its running verify has '
    'finished and it has left, or add it under a new name'
)
_REMOVED_WHILE_DRAINING = (
    'still draining, and its removal dropped the entry it runs under, so it cannot be undrained; '
    'reload again once its running verify has finished and it has left, or add it under a new name'
)


@dataclass(frozen=True)
class HostChange:
    """One name's move; *entry* is the runner entry the name has after the reload, if any."""

    name: str
    action: HostAction
    entry: VerifyRunnerConfig | None
    reason: str
    changed_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class HostPlan:
    changes: tuple[HostChange, ...]
    runners_to_write: tuple[VerifyRunnerConfig, ...]


def plan_host_changes(
    live: Sequence[VerifyRunnerConfig],
    fresh: Sequence[VerifyRunnerConfig],
    *,
    gate_available: bool,
    draining: frozenset[str],
) -> HostPlan:
    live_by_name = {runner.name: runner for runner in live}
    fresh_by_name = {runner.name: runner for runner in fresh}
    names = [*fresh_by_name, *(name for name in live_by_name if name not in fresh_by_name)]
    changes = tuple(
        _classify(
            name, live_by_name.get(name), fresh_by_name.get(name),
            gate_available=gate_available, draining=name in draining,
        )
        for name in names
    )
    written = {change.name: change.entry for change in changes}
    runners_to_write = tuple(entry for name in fresh_by_name if (entry := written[name]) is not None)
    return HostPlan(changes=changes, runners_to_write=runners_to_write)


def host_report_rows(
    plan: HostPlan, *, reloaded: bool, error: str | None, speculation_headroom: int,
) -> list[dict[str, Any]]:
    """One reload-report row per name that moved; a rolled-back reload applied none of them."""
    return [
        {
            'name': change.name,
            'action': change.action,
            'disposition': _DISPOSITIONS[change.action] if reloaded else 'refused',
            'reason': change.reason if reloaded else (error or 'the reload was not applied'),
            'speculation_headroom': speculation_headroom,
        }
        for change in plan.changes
        if change.action != 'unchanged'
    ]


def _enabled(entry: VerifyRunnerConfig | None) -> TypeGuard[VerifyRunnerConfig]:
    return entry is not None and entry.enabled


def _classify(
    name: str,
    live: VerifyRunnerConfig | None,
    fresh: VerifyRunnerConfig | None,
    *,
    gate_available: bool,
    draining: bool,
) -> HostChange:
    if _enabled(fresh) and not _enabled(live):
        return _entering(name, live, fresh, gate_available=gate_available, draining=draining)
    if _enabled(live) and _enabled(fresh):
        return _staying(name, live, fresh)
    if _enabled(live):
        return _leaving(name, live, fresh)
    if draining and live is None:
        return HostChange(name, 'refused', None, _REMOVED_WHILE_DRAINING)
    entry = _keep_identity(live, fresh) if draining else fresh
    return HostChange(name, 'unchanged', entry, 'not enabled before or after the reload')


def _entering(
    name: str,
    live: VerifyRunnerConfig | None,
    fresh: VerifyRunnerConfig,
    *,
    gate_available: bool,
    draining: bool,
) -> HostChange:
    if not gate_available:
        return HostChange(name, 'refused', live, _NO_GATE)
    if not draining:
        return HostChange(
            name, 'admit', fresh,
            'enabled: benched in class admission until ensure-gate passes and a probe is clean',
        )
    if live is None:
        return HostChange(name, 'refused', live, _REMOVED_WHILE_DRAINING)
    changed = _changed_fields(IDENTITY_FIELDS, live, fresh)
    if changed:
        return HostChange(name, 'refused', live, _STILL_DRAINING, changed)
    return HostChange(name, 'undrain', fresh, 'enabled again while draining: it keeps its running lease')


def _staying(name: str, live: VerifyRunnerConfig, fresh: VerifyRunnerConfig) -> HostChange:
    identity = _changed_fields(IDENTITY_FIELDS, live, fresh)
    if identity:
        return HostChange(
            name, 'refused', live,
            f'identity fields changed ({", ".join(identity)}); restart to apply them, '
            'or add the host under a new name and disable this one',
            identity,
        )
    tuned = _changed_fields(LIVE_FIELDS, live, fresh)
    if tuned:
        return HostChange(name, 'retune', fresh, f'live fields changed: {", ".join(tuned)}', tuned)
    return HostChange(name, 'unchanged', fresh, 'no field changed')


def _leaving(name: str, live: VerifyRunnerConfig, fresh: VerifyRunnerConfig | None) -> HostChange:
    entry = _keep_identity(live, fresh)
    held = _changed_fields(IDENTITY_FIELDS, entry, fresh) if entry is not None and fresh is not None else ()
    reason = 'disabled or removed: a running verify drains to its verdict, then the host leaves'
    if held:
        reason += f'; its identity edits ({", ".join(held)}) are written at the first reload after it has left'
    return HostChange(name, 'retire', entry, reason, held)


def _keep_identity(
    live: VerifyRunnerConfig | None, fresh: VerifyRunnerConfig | None,
) -> VerifyRunnerConfig | None:
    """*fresh*, with *live*'s identity: a host that may still hold a lease keeps the identity it was built with."""
    if live is None or fresh is None:
        return fresh
    return fresh.model_copy(update={field: getattr(live, field) for field in IDENTITY_FIELDS})


def _changed_fields(
    fields: frozenset[str], old: VerifyRunnerConfig, new: VerifyRunnerConfig,
) -> tuple[str, ...]:
    return tuple(field for field in VerifyRunnerConfig.model_fields if field in fields
                 and getattr(old, field) != getattr(new, field))
