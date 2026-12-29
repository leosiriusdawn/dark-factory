"""The files one verify streams its legs into when its worktree keeps no logs.

Each run of a leg gets a file of its own, so a retry never overwrites the run it repeats.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from itertools import count, takewhile
from pathlib import Path

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LegLogs:
    """``<root>/<module>/<leg>.run-<n>.log``, *n* counting from 1."""

    root: Path

    def new_run(self, module: str, leg: str) -> Path | None:
        """The file for the leg's next run, its directory made; None, with a warning, when that fails."""
        directory = self.root / module
        try:
            directory.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.warning('leg logs: %s of %s runs unlogged: cannot make %s: %s', leg, module, directory, exc)
            return None
        return self._run(module, leg, len(self._kept(module, leg)) + 1)

    def last_run(self, module: str, leg: str) -> Path | None:
        kept = self._kept(module, leg)
        return kept[-1] if kept else None

    def _kept(self, module: str, leg: str) -> list[Path]:
        return list(takewhile(Path.exists, (self._run(module, leg, n) for n in count(1))))

    def _run(self, module: str, leg: str, n: int) -> Path:
        return self.root / module / f'{leg}.run-{n}.log'
