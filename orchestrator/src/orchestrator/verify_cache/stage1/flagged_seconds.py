"""Older observed passes' flagged tests' seconds, kept one file per pass. Keeping them is sound because an observed
pass's observation files never change once its record is written, so each module's seconds are read once in the
pass's lifetime instead of on every report run."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.observation_store import TestRef

FLAGGED_SECONDS_DIRNAME = 'flagged-seconds'
MEMO_FORMAT = 1

_Modules = dict[str, list[tuple[str, float]]]


@dataclass(frozen=True)
class FlaggedSecondsMemo:
    """Each kept pass's modules' test seconds in ``<directory>/<pass>.json``, as
    ``{"format": 1, "modules": {module: [[nodeid, seconds], ...]}}``. A file that is unreadable, malformed or of
    another format holds nothing, and the next :meth:`keep` of its pass overwrites it."""

    directory: Path

    def held(self, pass_name: str, module: str) -> Mapping[TestRef, float] | None:
        """The seconds kept for *module* of *pass_name*, or None when none are."""
        entries = self._modules(pass_name).get(module)
        if entries is None:
            return None
        return MappingProxyType({TestRef(module, nodeid): seconds for nodeid, seconds in entries})

    def keep(self, pass_name: str, module: str, seconds: Mapping[TestRef, float]) -> None:
        """Keep *seconds*, all of tests of *module*, as that module's entry of *pass_name*, replacing any before."""
        strays = sorted(ref.module for ref in seconds if ref.module != module)
        if strays:
            raise ValueError(f'seconds kept for module {module!r} must be of its tests, got tests of {strays!r}')
        modules = self._modules(pass_name)
        modules[module] = sorted((ref.test, figure) for ref, figure in seconds.items())
        payload = {'format': MEMO_FORMAT, 'modules': {name: [list(entry) for entry in entries] for name, entries in modules.items()}}
        atomic_write_text(self._path(pass_name), json.dumps(payload, sort_keys=True), mkdir=True)

    def prune(self, pass_names: Collection[str]) -> None:
        """Delete the file of every pass not in *pass_names*."""
        if not self.directory.is_dir():
            return
        for path in self.directory.glob('*.json'):
            if path.stem not in pass_names:
                path.unlink(missing_ok=True)

    def _path(self, pass_name: str) -> Path:
        return self.directory / f'{pass_name}.json'

    def _modules(self, pass_name: str) -> _Modules:
        try:
            payload = json.loads(self._path(pass_name).read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {}
        return _parsed(payload) or {}


def _parsed(payload: object) -> _Modules | None:
    if not isinstance(payload, dict) or payload.get('format') != MEMO_FORMAT:
        return None
    modules = payload.get('modules')
    if not isinstance(modules, dict):
        return None
    parsed: _Modules = {}
    for module, entries in modules.items():
        if not isinstance(entries, list):
            return None
        pairs = [_pair(entry) for entry in entries]
        if any(pair is None for pair in pairs):
            return None
        parsed[module] = [pair for pair in pairs if pair is not None]
    return parsed


def _pair(entry: object) -> tuple[str, float] | None:
    if not isinstance(entry, list) or len(entry) != 2:
        return None
    nodeid, seconds = entry
    if not isinstance(nodeid, str) or isinstance(seconds, bool) or not isinstance(seconds, int | float):
        return None
    return nodeid, float(seconds)
