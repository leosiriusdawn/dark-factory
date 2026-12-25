"""How the numeric leg's nextest output names its failing tests, spelled as reify's leg-native confirm spells them."""

from __future__ import annotations

import re
from typing import Final

from orchestrator.offline_lane_records import FIRST_LINE_MAX_CHARS, FailureRecord

RELEASE_CARGO_PROFILE: Final = 'release'
# reify's confirm id for a test of any non-release profile; the contract's home is
# reify scripts/reify_verify/policy.py::PROFILE_TABLE confirm_id_suffix.
DEBUG_PROFILE_SUFFIX: Final = ' (debug profile)'

_CARGO_FINISHED = re.compile(r'^\s*Finished `(?P<profile>[^`]+)` profile\b')
_NEXTEST_STARTING = re.compile(r'^\s*Starting \d+ tests? across \d+ binar(?:y|ies)\b')
_RETRY = r'(?:TRY \d+ )?'
_DURATION = r' \[\s*\d+(?:\.\d+)?s\]'
_STATUS_LINE = re.compile(
    rf'^\s*(?P<line>{_RETRY}(?P<status>FAIL|TIMEOUT|ABORT|LEAK-FAIL|SIG[A-Z0-9]+){_DURATION}\s+'
    r'(?:\(\s*\d+/\d+\)\s+)?(?P<binary>\S+) (?P<test>\S+))\s*$'
)
_TIMEOUT_PREFIX = re.compile(rf'{_RETRY}TIMEOUT{_DURATION} ')


def _spelling(profile: str | None) -> str | None:
    """The suffix a run of cargo *profile* adds to its test names; None when the profile is unknown."""
    if profile is None:
        return None
    return '' if profile == RELEASE_CARGO_PROFILE else DEBUG_PROFILE_SUFFIX


def nextest_failures(text: str) -> tuple[FailureRecord, ...]:
    """One record per nextest failing status line in *text*, each test spelled for its run's cargo profile.

    A run's profile is the last cargo ``Finished`` line before its nextest ``Starting`` line.
    A line outside any run, or in a run whose profile is unknown, records nothing.
    """
    profile: str | None = None
    suffix: str | None = None
    records: dict[tuple[str, str], FailureRecord] = {}
    for line in text.splitlines():
        if finished := _CARGO_FINISHED.match(line):
            profile = finished.group('profile')
        elif _NEXTEST_STARTING.match(line):
            suffix = _spelling(profile)
        elif suffix is not None and (status := _STATUS_LINE.match(line)):
            record = FailureRecord(
                status.group('test') + suffix, 'failed', status.group('line')[:FIRST_LINE_MAX_CHARS],
            )
            records.setdefault((record.node, record.first_line), record)
    return tuple(records.values())


def is_nextest_timeout(first_line: str) -> bool:
    """Whether a recorded status line is nextest's terminate-after TIMEOUT, the test's own wall-clock budget."""
    return _TIMEOUT_PREFIX.match(first_line) is not None
