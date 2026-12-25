"""Shared fakes for the ``build_cache`` tests: one facts builder, the facts
several files name, and a reader of the observation log that
``orchestrator/src/orchestrator/build_cache_observer.py::BuildCacheObserver``
writes (plans/canonical-build-path-shared-cache-prd.md C9 and C10).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from shared.project_layout import verify_logs_dir

from orchestrator.build_cache_facts import (
    BuildCacheFacts,
    BuildMode,
    CacheBackend,
    CachePolicy,
    CacheReason,
)
from orchestrator.build_cache_observer import OBSERVATIONS_FILENAME


def facts(
    mode: BuildMode = BuildMode.CANON,
    reason: CacheReason = CacheReason.NONE,
    backend: CacheBackend = CacheBackend.SHARED,
    policy: CachePolicy = CachePolicy.SHARED,
    *,
    expect_canon: bool = False,
    hits: int = 0,
    misses: int = 0,
    write_errors: int = 0,
    uncached_machine_flags: int = 0,
    detached_server: int = 0,
    wall_secs: float = 0.0,
    cpu_secs: float = 0.0,
) -> BuildCacheFacts:
    return BuildCacheFacts(
        mode=mode, backend=backend, policy=policy, reason=reason, hits=hits, misses=misses,
        write_errors=write_errors, uncached_machine_flags=uncached_machine_flags,
        detached_server=detached_server, wall_secs=wall_secs, cpu_secs=cpu_secs,
        expect_canon=expect_canon,
    )


SHARED_OK = facts(hits=10, misses=2, wall_secs=1.5, cpu_secs=4.0)
FALLBACK = facts(reason=CacheReason.STORE_UNREACHABLE, backend=CacheBackend.LOCAL_FALLBACK, misses=12)


def observations_path(root: Path) -> Path:
    """The observation log of the project at *root*."""
    return verify_logs_dir(root) / OBSERVATIONS_FILENAME


def observation_rows(root: Path) -> list[dict[str, Any]]:
    """Every row of *root*'s observation log, oldest first; none when there is no log."""
    path = observations_path(root)
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]
