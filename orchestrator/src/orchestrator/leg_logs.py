"""The files one verify streams its legs into when its worktree keeps no logs, and its runs killed at their timeout.

Each run of a leg gets a file of its own, so a retry never overwrites the run it repeats.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from itertools import count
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
        runs = (directory / f'{leg}.run-{n}.log' for n in count(1))
        return next(run for run in runs if not run.exists())


@dataclass(frozen=True)
class KilledRun:
    """One run of a leg that was killed at its command timeout.

    ``log`` is the file it streamed to, None when it streamed nowhere;
    ``run_again`` is True when a later run of the leg replaced its result.
    """

    unit: str
    reason: str
    log: Path | None
    run_again: bool
