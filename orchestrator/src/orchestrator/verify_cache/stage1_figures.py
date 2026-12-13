"""The stage-1 report's key figures (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

measure_figures runs the bounded keying run over the store as the report read it; the figures are read from the
records that run keeps. Synchronous: the report calls it off its event loop (INV-8). Imports no df_* module.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.stage1.keying_run import KeyingLimits, KeyingRun, advance
from orchestrator.verify_cache.stage1.passes import NoProducer, ReadPasses


@dataclass(frozen=True)
class FigureInputs:
    """What the figures read: the observed tree, the main checkout whose records and runs.db they use, the keying
    budgets, the time they are measured at, and the ref of main the landings run up to."""

    tree: Path
    main_checkout: Path
    runs_db: Path
    keying: KeyingLimits
    now: datetime
    main_ref: str


@dataclass(frozen=True)
class Figures:
    """This run's keying progress."""

    progress: KeyingRun


def measure_figures(inputs: FigureInputs, read: ReadPasses | NoProducer) -> Figures:
    """Advance the keying of *read*'s observed passes and measure the figures from what is kept."""
    observed = read.observed if isinstance(read, ReadPasses) else ()
    progress = advance(
        observed, inputs.runs_db, inputs.tree, inputs.main_checkout, GitCli(inputs.main_checkout), inputs.keying,
        now=inputs.now, main_ref=inputs.main_ref,
    )
    return Figures(progress)
