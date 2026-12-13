"""Shared reader for the ``memory_metadata.schema_warning`` census lines.

The line shape is the one
``fused_memory/services/memory_metadata_census.py::emit_schema_warnings`` logs,
one line per violation, each carrying a ``code=<code>`` token.
"""

from __future__ import annotations

import pytest

from fused_memory.services.memory_metadata_census import CENSUS_ANCHOR


def census_messages(caplog: pytest.LogCaptureFixture, code: str) -> list[str]:
    """The full census messages in *caplog* carrying ``code=<code>``."""
    messages = (record.getMessage() for record in caplog.records)
    return [
        message for message in messages
        if CENSUS_ANCHOR in message and f'code={code}' in message.split()
    ]
