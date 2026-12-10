"""The five fall-back places of plans/verify-result-cache-prd-a7-per-test.md A7.8 stay
fixed, read through the verify cache's source model (task 13313)."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.verify_cache.source_model import SourceModel, fallback_places, model

REPO_ROOT = Path(__file__).resolve().parents[2]

FIXED_FUNCTIONS = (
    pytest.param('fused-memory/tests/_fm_httpx_leaks.py', 'track_async_httpx_clients', id='B1'),
    pytest.param(
        'orchestrator/src/orchestrator/config.py', 'MergeDeepConfig._validate_depth_table', id='B2',
    ),
    pytest.param(
        'fused-memory/src/fused_memory/services/mem0_write_retry.py',
        'Mem0RetryPolicy.__post_init__',
        id='B3',
    ),
    pytest.param('orchestrator/tests/_orch_helpers.py', 'pydantic_spec', id='B4'),
)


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


@pytest.mark.parametrize(('path', 'qualname'), FIXED_FUNCTIONS)
def test_the_fixed_function_is_not_a_fallback_place(path: str, qualname: str):
    source = _source(path)

    assert qualname in source.functions, f'{qualname} is not a function of {path}'
    inside = [
        place for place in fallback_places(source, path)
        if place.qualname == qualname or place.qualname.startswith(f'{qualname}.')
    ]
    assert inside == [], f'fall-back places in {path}::{qualname}: {inside!r}'
