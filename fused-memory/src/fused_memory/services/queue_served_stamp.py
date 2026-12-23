"""The stamp DurableWriteQueue.start() writes, naming the process that served a queue folder (plans/fm-cross-process-identity-exclusion-prd.md ε; consumed by ζ)."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from shared import process_identity
from shared.process_identity import ProcessIdentity

#: The ``queue_meta`` key the stamp is stored under.
SERVED_BY_KEY: Final = 'served_by'

#: Each flat JSON field and the JSON type it must carry.
_FIELD_TYPES: Final[dict[str, type]] = {
    'pid': int,
    'start_ticks': int,
    'boot_id': str,
    'host': str,
    'served_at': str,
    'data_dir': str,
}

#: How much of a malformed row the error message quotes; ``.text`` keeps it whole.
_QUOTED_TEXT_CHARS: Final = 200


class ServedStampMalformed(ValueError):
    """The ``served_by`` row holds something that is not a served stamp.

    Distinct from "never served" (no row), which reads as None.
    """

    def __init__(self, text: str, reason: str) -> None:
        super().__init__(
            f'queue_meta row {SERVED_BY_KEY!r} is not a served stamp ({reason}): '
            f'{text[:_QUOTED_TEXT_CHARS]!r}'
        )
        self.text = text
        self.reason = reason


@dataclass(frozen=True)
class ServedStamp:
    """Which process served a queue folder, when, and the folder's resolved path."""

    process: ProcessIdentity
    served_at: datetime
    data_dir: str

    def __post_init__(self) -> None:
        if self.served_at.utcoffset() is None:
            raise ValueError(f'ServedStamp.served_at must be timezone-aware, got {self.served_at!r}')
        if not os.path.isabs(self.data_dir):
            raise ValueError(f'ServedStamp.data_dir must be an absolute path, got {self.data_dir!r}')

    @classmethod
    def capture(cls, data_dir: Path, *, served_at: datetime) -> ServedStamp:
        """This process's stamp for *data_dir*; sync /proc and filesystem reads, so run it off the loop.

        ProcessIdentityUnreadable propagates.
        """
        pid = os.getpid()
        identity = process_identity.capture(pid)
        if identity is None:
            raise RuntimeError(
                f'process_identity.capture({pid}) found no process for this running process'
            )
        return cls(process=identity, served_at=served_at, data_dir=os.path.realpath(data_dir))

    def to_json(self) -> str:
        """Flat, sorted JSON, so a read-only sqlite3 look at the row shows the pid directly."""
        return json.dumps({
            'boot_id': self.process.boot_id,
            'data_dir': self.data_dir,
            'host': self.process.host,
            'pid': self.process.pid,
            'served_at': self.served_at.isoformat(),
            'start_ticks': self.process.start_ticks,
        }, sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> ServedStamp:
        """The stamp *text* encodes; ServedStampMalformed when it encodes none."""
        try:
            fields = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ServedStampMalformed(text, f'not JSON: {exc}') from exc
        if not isinstance(fields, dict):
            raise ServedStampMalformed(text, f'not a JSON object but {type(fields).__name__}')
        for name, kind in _FIELD_TYPES.items():
            if name not in fields:
                raise ServedStampMalformed(text, f'missing field {name!r}')
            value = fields[name]
            # bool is an int subclass, and a JSON true is no pid.
            if isinstance(value, bool) or not isinstance(value, kind):
                raise ServedStampMalformed(
                    text, f'field {name!r} is {type(value).__name__}, not {kind.__name__}',
                )
        try:
            return cls(
                process=ProcessIdentity(
                    pid=fields['pid'],
                    start_ticks=fields['start_ticks'],
                    boot_id=fields['boot_id'],
                    host=fields['host'],
                ),
                served_at=datetime.fromisoformat(fields['served_at']),
                data_dir=fields['data_dir'],
            )
        except ValueError as exc:
            raise ServedStampMalformed(text, str(exc)) from exc
