"""Shared test kit: Claude CLI transcript records around a ``deferred_tools_delta``.

Built in the shapes the CLI writes, measured 2026-12-15 on archived
transcripts: dark-factory task 13886 session 4f9bc107 line 8 (a first start
whose delta fails plan-tools with CONNECT_TIMEOUT); reify task 9347 session
5020d28c line 7 (plan-tools and reify-debug both failed) and line 993 (a
``--resume`` whose delta re-adds plan-tools); reify task 11513 session
74861a60 line 2530 (a resume failing plan-tools again) and line 2718 (the next
resume re-adding it). Every record carries an ISO timestamp, and a resumed
process's delta is a diff whose ``failedMcpServers`` is that process's full
failure set.

Consumers import by bare module name (``from _deferred_tools_delta import
...``): ``conftest.py`` prepends ``shared/tests`` to ``sys.path``. The leading
underscore keeps pytest from collecting it.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

__all__ = ['assistant', 'delta', 'failed_entry', 'iso', 'user']


def iso(moment: datetime) -> str:
    """*moment* in the CLI's ``...Z`` millisecond form."""
    return moment.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def _stamp(timestamp: datetime | str | None) -> dict:
    if timestamp is None:
        return {}
    return {'timestamp': timestamp if isinstance(timestamp, str) else iso(timestamp)}


def delta(
    *,
    timestamp: datetime | str | None,
    added: Iterable[str] = (),
    removed: Iterable[str] = (),
    readded: Iterable[str] = (),
    failed: Iterable[object] | None = None,
) -> dict:
    """A deferred_tools_delta attachment record; ``failed=None`` omits ``failedMcpServers`` (an older CLI)."""
    attachment: dict = {
        'type': 'deferred_tools_delta',
        'addedNames': list(added),
        'removedNames': list(removed),
        'readdedNames': list(readded),
        'pendingMcpServers': [],
        'needsAuthMcpServers': [],
    }
    if failed is not None:
        attachment['failedMcpServers'] = list(failed)
    return {'type': 'attachment', **_stamp(timestamp), 'attachment': attachment}


def failed_entry(name: str, error_code: str | None, *, will_retry: str | None = None) -> dict:
    """One ``failedMcpServers`` entry; ``error_code=None`` omits ``errorCode``."""
    entry: dict = {'name': name, 'error': f'{name}: connection failed'}
    if error_code is not None:
        entry['errorCode'] = error_code
    if will_retry is not None:
        entry['willRetry'] = will_retry
    return entry


def assistant(timestamp: datetime | str | None) -> dict:
    """An assistant record (one content block)."""
    return {
        'type': 'assistant',
        **_stamp(timestamp),
        'message': {'id': 'msg_01', 'model': 'claude-opus-5', 'role': 'assistant', 'content': []},
    }


def user(timestamp: datetime | str | None) -> dict:
    """A user record."""
    return {'type': 'user', **_stamp(timestamp), 'message': {'role': 'user', 'content': 'go'}}
