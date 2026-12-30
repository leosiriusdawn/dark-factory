"""Metadata shapes that are NOT a child; shared by test_memory_metadata.py and test_topic_anchor.py, so neither test file imports the other."""

from __future__ import annotations

from fused_memory.memory_metadata import AMENDMENT_KIND, PARENT_ID_KEY, SIGHTING_KIND

#: ``(label, meta)`` rows that ``memory_metadata.child_parent_id`` must answer
#: with ``None``.  A row's ``meta`` may be ``None`` or not a mapping at all.
NOT_A_CHILD: tuple[tuple[str, object], ...] = (
    ('no metadata', None),
    ('empty metadata', {}),
    ('parent without kind', {PARENT_ID_KEY: 'p1'}),
    ('kind outside CHILD_KINDS', {'kind': 'note', PARENT_ID_KEY: 'p1'}),
    ('kind None', {'kind': None, PARENT_ID_KEY: 'p1'}),
    ('parent absent', {'kind': SIGHTING_KIND}),
    ('parent None', {'kind': SIGHTING_KIND, PARENT_ID_KEY: None}),
    ('parent empty', {'kind': SIGHTING_KIND, PARENT_ID_KEY: ''}),
    ('parent int', {'kind': SIGHTING_KIND, PARENT_ID_KEY: 7}),
    ('parent list', {'kind': AMENDMENT_KIND, PARENT_ID_KEY: ['p1']}),
    ('kind unhashable', {'kind': ['sighting'], PARENT_ID_KEY: 'p1'}),
    ('kind a dict', {'kind': {'amendment': 1}, PARENT_ID_KEY: 'p1'}),
    ('metadata not a mapping', ['kind']),
)
