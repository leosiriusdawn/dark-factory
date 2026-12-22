"""Unlocked enumeration and tolerant reading of escalation record files across the queue root and its archive."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Literal

from shared import escalation_layout

from escalation.models import Escalation, UnknownEscalationValue

logger = logging.getLogger(__name__)


def iter_all_escalation_paths(escalations_dir: Path) -> Iterator[Path]:
    """Yield every ``esc-*.json`` path under *escalations_dir* and its archive subtree.

    The queue root is scanned first, then ``shared.escalation_layout.ARCHIVE_SUBDIR``
    recursively.
    Paths are deduplicated by stem: a root copy wins over any archive copy of
    the same id, and an id present under several dated archive subdirs is
    yielded once.  A missing or non-directory *escalations_dir* yields nothing.
    """
    escalations_dir = Path(escalations_dir)
    if not escalations_dir.is_dir():
        return

    seen: set[str] = set()

    for path in escalations_dir.glob('esc-*.json'):
        seen.add(path.stem)
        yield path

    archive_root = escalations_dir / escalation_layout.ARCHIVE_SUBDIR
    if archive_root.exists():
        for path in archive_root.rglob('esc-*.json'):
            if path.stem not in seen:
                seen.add(path.stem)
                yield path


#: Default parse-failure tuple for :func:`read_escalation_for_scan`.
#: UnknownEscalationValue (a closed field outside its vocabulary, or malformed
#: evidence) is a per-record content fault, so a scan skips that one file.  Still
#: deliberately NOT widened to bare ``ValueError``: any other validation
#: ``ValueError`` raised by ``Escalation.from_json`` must surface to a queue
#: caller.  Callers that must survive any malformed file pass
#: :data:`TOLERANT_PARSE_ERRORS`.
_SCAN_PARSE_ERRORS: tuple[type[BaseException], ...] = (
    json.JSONDecodeError, KeyError, TypeError, UnknownEscalationValue,
)

#: The parse-failure tuple of a reader that must survive any malformed record
#: file by skipping it: the startup sweep's passes and the archive prune.  Bare
#: ``ValueError`` covers every validation failure of ``Escalation.from_json``
#: and, as its subclass, the ``UnicodeDecodeError`` of an undecodable file.
#: Defined once so those readers cannot drift apart; a reader that must let a
#: validation fault surface keeps the default tuple instead.
TOLERANT_PARSE_ERRORS: tuple[type[BaseException], ...] = (
    json.JSONDecodeError, KeyError, TypeError, ValueError,
)


#: The closed set of outcomes :func:`read_escalation_for_scan` reports.  A
#: return outside it is a type error; pyright's basic mode does not flag a
#: caller's ``==`` against a misspelt reason.
ScanReason = Literal['ok', 'vanished', 'unreadable', 'unparsable']


def read_escalation_for_scan(
    path: Path, *, context: str,
    parse_errors: tuple[type[BaseException], ...] = _SCAN_PARSE_ERRORS,
) -> tuple[Escalation | None, ScanReason]:
    """Read and parse one escalation file during an unlocked directory scan.

    Returns ``(esc, 'ok')`` on success, or ``(None, reason)`` where *reason* is:

    - ``'vanished'`` -- the file was moved or pruned between the listing and
      this read (expected concurrent behaviour); logged at DEBUG.
    - ``'unreadable'`` -- any other ``OSError`` on a file that is present
      (EACCES, EIO, fd exhaustion); logged at WARNING, worded apart from the
      parse channel.
    - ``'unparsable'`` -- the content did not decode or parse; logged at
      WARNING as ``Failed to parse``, and the file is left where it was.

    *context* names the calling scan and prefixes every log line.
    *parse_errors* is the caller's tuple, and decode faults follow it: a
    ``UnicodeDecodeError`` is caught only when the tuple covers it, and
    otherwise propagates.  ``FileNotFoundError`` is caught before ``OSError``
    because it subclasses it; one clause would merge 'vanished' into
    'unreadable'.
    """
    try:
        text = path.read_text()
    except FileNotFoundError:
        logger.debug(
            '%s: %s vanished mid-scan (archived or pruned concurrently); skipping',
            context, path,
        )
        return None, 'vanished'
    except parse_errors as e:
        # read_text() decodes, so a decode fault surfaces here, not at from_json.
        logger.warning('%s: Failed to parse %s: %s', context, path, e)
        return None, 'unparsable'
    except OSError as e:
        logger.warning('%s: failed to read %s: %s', context, path, e)
        return None, 'unreadable'

    try:
        return Escalation.from_json(text), 'ok'
    except parse_errors as e:
        logger.warning('%s: Failed to parse %s: %s', context, path, e)
        return None, 'unparsable'
