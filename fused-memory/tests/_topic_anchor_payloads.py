"""The raw canonical scroll payload the topic-anchor pin resolves a topic to.

Shared by the pin's unit suite (``tests/test_topic_anchor.py``) and its
service-seam suite (``tests/test_memory_service_topic_anchored_recall.py``),
so neither test file imports the other.
"""

from __future__ import annotations

TOPIC = 'harness-layout-gate-decision-rule'
CANONICAL_ID = 'canonical-0001'
CANONICAL_BODY = (
    'The consolidated canonical for the harness layout gate decision rule, '
    'carrying every claim the narrow siblings each carry only one of.'
)


def canonical_payload(
    id_: str = CANONICAL_ID,
    *,
    topic: str = TOPIC,
    category: str = 'procedural_knowledge',
    **extra: object,
) -> dict:
    """The raw scroll dict get_memories_by_metadata returns.

    NOTE the body sits under the raw payload key ``'data'``, NOT ``'memory'``:
    a scroll payload is a FULL raw Qdrant payload, not a Mem0 *search item*, so
    the ``fused_memory/utils/mem0_content_keys.py::MEM0_CONTENT_KEYS`` fallback order ('data' -> 'memory' -> 'content')
    is what turns it into text. Crucially it carries NO ``store_score`` — see
    ``tests/test_topic_anchor.py::TestTopicPinScoreContract`` for why that absence
    is load-bearing.
    """
    metadata: dict = {
        'canonical': True,
        'topic': topic,
        'category': category,
        'data': CANONICAL_BODY,
    }
    metadata.update(extra)
    return {
        'id': id_,
        'created_at': '2026-08-09T00:00:00+00:00',
        'metadata': metadata,
    }
