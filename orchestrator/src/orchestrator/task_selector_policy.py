"""The task-role selector's policy dimension: blanket triggers, the diff paths that run whole legs."""
from __future__ import annotations

import fnmatch
import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence

from orchestrator.task_selector_config import BlanketScope, BlanketTrigger


def blanket_legs(
    triggers: Iterable[BlanketTrigger], diff_paths: Iterable[str], leg_prefixes: Sequence[str],
) -> Mapping[str, str]:
    """Each leg among *leg_prefixes* a trigger fires for, mapped to the first diff path that fired it."""
    triggers = tuple(triggers)
    matches = ((path, trigger) for path in diff_paths for trigger in triggers if fnmatch.fnmatchcase(path, trigger.glob))
    fired: dict[str, str] = {}
    for path, trigger in matches:
        for leg in _legs_fired(trigger.scope, path, leg_prefixes):
            fired.setdefault(leg, path)
    return fired


def registry_sha(triggers: Iterable[BlanketTrigger]) -> str:
    """The identity of a trigger registry, recorded with each selection it decided."""
    canonical = json.dumps([[trigger.glob, str(trigger.scope)] for trigger in triggers], separators=(',', ':'))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _legs_fired(scope: BlanketScope, path: str, leg_prefixes: Sequence[str]) -> tuple[str, ...]:
    if scope is BlanketScope.ALL:
        return tuple(leg_prefixes)
    owner = _owning_leg(path, leg_prefixes)
    return () if owner is None else (owner,)


def _owning_leg(path: str, leg_prefixes: Sequence[str]) -> str | None:
    owners = [leg for leg in leg_prefixes if leg == '' or path == leg or path.startswith(f'{leg}/')]
    return max(owners, key=len, default=None)
