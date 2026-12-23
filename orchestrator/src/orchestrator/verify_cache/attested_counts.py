"""The test-count attestation of a verify test leg the orchestrator cannot instrument.

A test leg that is not a structured pytest command gets no injected junit
report, so the orchestrator cannot count its tests. Such a leg may attest
them: it writes ``{"schema": TEST_COUNTS_SCHEMA, "selected": N, "reported": M}``
to the path named by ``$DF_VERIFY_TEST_COUNTS``. The verify cache admits the
leg's green only when the two counts agree (``verify_cache/policy.py``), and
without an attestation never.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from orchestrator.verify_cache.wire import typed_field, wire_fields

logger = logging.getLogger(__name__)

TEST_COUNTS_ENV: Final = 'DF_VERIFY_TEST_COUNTS'
TEST_COUNTS_SCHEMA: Final = 'df.verify-test-counts/1'

_FIELDS: Final = frozenset({'schema', 'selected', 'reported'})


@dataclass(frozen=True)
class AttestedCounts:
    """How many tests a leg's runners reported, and how many they selected."""

    reported: int
    selected: int

    def __post_init__(self) -> None:
        for name in ('reported', 'selected'):
            value = getattr(self, name)
            if value < 0:
                raise ValueError(f'an attested count cannot be negative: {name}={value}')


def attestation_path(report: Path) -> Path:
    """The attestation beside a leg's planned junit *report*: its full file name plus ``.counts.json``."""
    return report.with_name(report.name + '.counts.json')


def read_attestation(path: Path) -> AttestedCounts | None:
    """The counts attested at *path*; None when it is absent, and None with a warning when it is malformed. Never raises."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as exc:
        logger.warning('test-count attestation %s is unreadable: %s: %s', path, type(exc).__name__, exc)
        return None
    try:
        return _decode(json.loads(data.decode('utf-8')))
    except (TypeError, ValueError, RecursionError) as exc:
        logger.warning('test-count attestation %s is malformed: %s: %s', path, type(exc).__name__, exc)
        return None


def _decode(raw: object) -> AttestedCounts:
    where = 'test-count attestation'
    fields = wire_fields(raw, _FIELDS, where)
    schema = typed_field(fields, 'schema', str, where)
    if schema != TEST_COUNTS_SCHEMA:
        raise ValueError(f'{where} schema is {schema!r}, expected {TEST_COUNTS_SCHEMA!r}')
    return AttestedCounts(
        reported=typed_field(fields, 'reported', int, where),
        selected=typed_field(fields, 'selected', int, where),
    )
