"""The files one verify streams its legs into when its worktree keeps no logs: one file per run of a leg."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import count, takewhile
from pathlib import Path

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LegLogs:
    """``<root>/<module>/<leg>.run-<n>.log``, so a retry never overwrites the run it repeats."""

    root: Path

    def new_run(self, module: str, leg: str) -> Path | None:
        path = self._run(module, leg, len(self._kept(module, leg)) + 1)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.warning('leg logs: %s runs unlogged, because %s cannot be made: %s', leg, path.parent, exc)
            return None
        return path

    def last_run(self, module: str, leg: str) -> Path | None:
        kept = self._kept(module, leg)
        return kept[-1] if kept else None

    def _kept(self, module: str, leg: str) -> list[Path]:
        runs: Iterator[Path] = (self._run(module, leg, n) for n in count(1))
        return list(takewhile(Path.exists, runs))

    def _run(self, module: str, leg: str, n: int) -> Path:
        return self.root / module / f'{leg}.run-{n}.log'
