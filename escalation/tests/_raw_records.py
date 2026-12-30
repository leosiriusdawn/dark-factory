"""The one place a test writes an escalation record no ``Escalation`` can hold.

Construction parses status, severity and resolution_action and checks the
evidence shape (task 9687), so a record carrying an out-of-vocabulary value
can only reach disk as raw JSON. Tests that pin how readers and writers treat
such a record (a legacy file, an externally-written one) take a valid record's
JSON, override the fields under test, and write the result here.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from escalation.models import Escalation


def raw_record_text(esc: Escalation, **overrides: Any) -> str:
    """*esc*'s on-disk JSON with *overrides* applied verbatim, unparsed."""
    payload = esc.to_dict()
    payload.update(overrides)
    return json.dumps(payload, indent=2)


def write_raw_record(queue_dir: Path, esc: Escalation, **overrides: Any) -> Path:
    """Write *esc* with *overrides* to ``queue_dir/<id>.json`` and return the path.

    The file is named after the overridden ``id`` when one is given.
    """
    esc_id = overrides.get('id', esc.id)
    path = queue_dir / f'{esc_id}.json'
    path.write_text(raw_record_text(esc, **overrides))
    return path
