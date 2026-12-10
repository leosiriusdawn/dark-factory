"""The five fall-back places of plans/verify-result-cache-prd-a7-per-test.md A7.8 stay
fixed, read through the verify cache's source model (task 13313)."""

from __future__ import annotations

from pathlib import Path

from orchestrator.verify_cache.source_model import SourceModel, fallback_places, model

REPO_ROOT = Path(__file__).resolve().parents[2]


def _source(path: str) -> SourceModel:
    source = model((REPO_ROOT / path).read_bytes())
    assert source.syntax_error is None, f'{path}: {source.syntax_error}'
    return source


def test_the_spawn_seam_guard_holds_no_fallback_place():
    """The guard's hook pair runs around every orchestrator test, so a place anywhere
    in the file puts every orchestrator test on the widest key."""
    path = 'orchestrator/tests/_spawn_seam_guard.py'
    source = _source(path)

    assert {'snapshot_spawn_seams', 'restore_spawn_seams'} <= source.functions.keys()
    places = fallback_places(source, path)
    assert places == (), f'fall-back places in {path}: {places!r}'
