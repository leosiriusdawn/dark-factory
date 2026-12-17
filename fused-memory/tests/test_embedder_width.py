"""The width-refusal types and the one vector-width chokepoint helper (task 6800)."""

from __future__ import annotations

import pytest

from fused_memory.embedder.width import (
    ContainerFamily,
    EmbedderWidthMismatch,
    EmbedderWidthRefusal,
    EmbedderWidthUnverified,
    Store,
    require_vector_width,
)


class TestRequireVectorWidth:
    def test_matching_width_passes(self):
        assert require_vector_width(768, expected=768, family=ContainerFamily.GRAPH, container='g') is None

    def test_other_width_raises_mismatch_naming_both_widths(self):
        with pytest.raises(EmbedderWidthMismatch) as caught:
            require_vector_width(1536, expected=768, family=ContainerFamily.GRAPH, container='g')

        refusal = caught.value
        assert (refusal.family, refusal.container, refusal.configured, refusal.live) == (
            ContainerFamily.GRAPH, 'g', 768, 1536,
        )
        assert "'g'" in str(refusal)
        assert '768' in str(refusal)
        assert '1536' in str(refusal)


class TestErrorDicts:
    def test_mismatch_error_dict(self):
        refusal = EmbedderWidthMismatch(
            family=ContainerFamily.QDRANT_MEM0, container='fused_x', configured=768, live=1536,
        )

        assert refusal.to_error_dict() == {
            'error': str(refusal),
            'error_type': 'EmbedderWidthMismatch',
            'family': 'qdrant_mem0',
            'container': 'fused_x',
            'configured': 768,
            'live': 1536,
        }

    def test_mismatch_live_may_be_unknown_for_falkordb(self):
        refusal = EmbedderWidthMismatch(
            family=ContainerFamily.GRAPH, container='g', configured=768, live=None,
        )

        assert refusal.to_error_dict()['live'] is None
        assert '768' in str(refusal)

    def test_unverified_error_dict(self):
        refusal = EmbedderWidthUnverified(
            family=ContainerFamily.QDRANT_CURATOR, container='task_curator_x', configured=768,
            cause='TimeoutError: slow',
        )

        assert refusal.cause == 'TimeoutError: slow'
        assert refusal.to_error_dict() == {
            'error': str(refusal),
            'error_type': 'EmbedderWidthUnverified',
            'family': 'qdrant_curator',
            'container': 'task_curator_x',
            'configured': 768,
            'cause': 'TimeoutError: slow',
        }

    @pytest.mark.parametrize('cls', [EmbedderWidthMismatch, EmbedderWidthUnverified])
    def test_both_are_refusals(self, cls):
        assert issubclass(cls, EmbedderWidthRefusal)


class TestFamilies:
    @pytest.mark.parametrize(
        ('family', 'store'),
        [
            (ContainerFamily.QDRANT_MEM0, Store.QDRANT),
            (ContainerFamily.QDRANT_CURATOR, Store.QDRANT),
            (ContainerFamily.GRAPH, Store.FALKORDB),
        ],
    )
    def test_store_of_family(self, family, store):
        assert family.store is store
