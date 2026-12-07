"""A Harness primed to write one digest, and readers for the digest it writes.

Shared by the harness-digest test files, so none of them imports a builder
from another test file.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _harness_mock_rig import make_harness_with_mocks

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness


def ago(minutes: int) -> str:
    """The UTC ISO timestamp *minutes* before now, inside a fresh digest's window."""
    return (datetime.now(UTC) - timedelta(minutes=minutes)).isoformat()


async def digest_ready_harness(
    tmp_path: Path, cost_store_factory, *, submissions: int = 1, **config: Any,
) -> Harness:
    """A Harness whose next ``_maybe_write_digest`` writes into ``tmp_path / 'digests'``.

    *config* overrides or extends the OrchestratorConfig fields;
    ``project_root`` defaults to *tmp_path*.  *submissions* escalations are
    counted since the last digest, so the every-N gate fires.
    """
    harness, _, _ = make_harness_with_mocks(tmp_path)
    harness.config = OrchestratorConfig(
        **{
            'project_root': tmp_path,
            'digest_dir': str(tmp_path / 'digests'),
            'digest_every_n_escalations': 1,
            'digest_ewa_threshold': 999.0,
            **config,
        }
    )
    harness.cost_store = await cost_store_factory()
    harness._escalation_event_count = submissions
    harness._last_digest_event_count = 0
    harness._escalation_submit_count = submissions
    harness._last_digest_submit_count = 0
    return harness


def written_digest(tmp_path: Path) -> str:
    """The one digest the harness wrote under ``tmp_path / 'digests'``."""
    files = sorted((tmp_path / 'digests').glob('digest-*.md'))
    assert len(files) == 1, files
    return files[0].read_text()


def digest_section(markdown: str, heading: str) -> str:
    """The body of *heading*'s section, up to the next ``## `` heading."""
    return markdown.split(f'{heading}\n', 1)[1].split('\n## ', 1)[0]
