"""The payloads of captured ``'<event>: <sorted JSON>'`` log records.

services/foreign_hold_deferrals.py logs its events in that shape. Reading them
through here keeps the record format's test-side decoding in one place.

Lives outside conftest.py, under a module name unique across subprojects, for
the reason ``_ast_guard`` records.
"""

import json

import pytest


def json_event_records(
    caplog: pytest.LogCaptureFixture, event: str, *, level: int | None = None,
) -> list[dict[str, object]]:
    """Each captured *event* record's JSON payload, in order, at *level* when one is given."""
    prefix = f'{event}: '
    return [
        json.loads(record.getMessage().removeprefix(prefix))
        for record in caplog.records
        if record.getMessage().startswith(prefix) and level in (None, record.levelno)
    ]
