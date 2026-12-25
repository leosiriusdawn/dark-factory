"""Where reconciliation run transcripts are archived."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from shared.transcript_archive import resolve_archive_root

if TYPE_CHECKING:
    from fused_memory.config.schema import ReconciliationConfig

logger = logging.getLogger(__name__)


def recon_archive_root(config: ReconciliationConfig) -> Path | None:
    """Archive root for recon transcripts, or ``None`` when archival is off.

    The SINGLE composition home for both consumers — the ``BaseStage.run``
    producer hook and ``gc_run_config_dir``'s teardown hook — for the reason
    ``shared/src/shared/transcript_archive.py::resolve_archive_root`` gives
    (INV-5): a layout with one home in read and write but several in
    composition can still drift.

    Anchored at ``explore_codebase_root``, the cwd every recon stage runs in.
    That makes it ONE root for every project_id this server reconciles: recon
    is dark-factory's own agent work whatever project's memory it touches, so
    its transcripts are mined as dark-factory's. A relative anchor resolves
    against the process cwd; ``announce_recon_archive_root`` says so at start.

    ``resolve_archive_root`` is deliberately not total. A malformed config
    (e.g. a reload that lands a non-path root) disables archival with one
    WARNING instead of raising on the recon dispatch path — the posture the
    orchestrator's ``Harness._archive_available`` takes for the same call.
    """
    if not config.transcript_archive_enabled:
        return None
    try:
        return resolve_archive_root(
            config.explore_codebase_root, config.transcript_archive_root,
        )
    except (TypeError, ValueError) as exc:
        logger.warning(
            'recon transcript archival disabled: archive root unresolvable '
            '(explore_codebase_root=%r transcript_archive_root=%r): %s: %s',
            config.explore_codebase_root,
            config.transcript_archive_root,
            type(exc).__name__,
            exc,
        )
        return None


def announce_recon_archive_root(config: ReconciliationConfig) -> None:
    """Log, once at harness start, where recon transcripts will be archived.

    A relative root WARNs with its absolute resolution: it lands under the
    process cwd, which ``docs/legibility/legibility.yaml``'s
    ``agent_transcript_roots`` reach only when that cwd is the repo root.
    """
    archive_root = recon_archive_root(config)
    if archive_root is None:
        logger.info('recon transcript archival: disabled')
    elif archive_root.is_absolute():
        logger.info('recon transcript archive root: %s', archive_root)
    else:
        logger.warning(
            'recon transcript archive root %s is relative '
            '(explore_codebase_root=%r) and resolves against the process cwd '
            'to %s; set PROJECT_ROOT so the legibility miner finds it',
            archive_root,
            config.explore_codebase_root,
            Path.cwd() / archive_root,
        )
