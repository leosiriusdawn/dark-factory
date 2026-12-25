"""What a Claude CLI ``deferred_tools_delta`` record says about the MCP servers of the process that wrote it.

The CLI runs ``--output-format json`` and reports no MCP status, so the
transcript is the only witness. Each CLI process appends one delta once its
MCP servers have connected or failed; its ``failedMcpServers`` is that
process's full failure set (an older CLI omits the field: no failure). A
resumed session appends to the transcript an earlier process wrote, so only
records stamped at or after this process's spawn speak for it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime

from shared.transcript_fields import aware_timestamp

__all__ = [
    'DEFERRED_TOOLS_DELTA',
    'FailedMcpServer',
    'McpConnectReport',
    'delta_attachment',
    'latest_failed_servers',
    'mcp_connect_report',
]

DEFERRED_TOOLS_DELTA = 'deferred_tools_delta'


@dataclass(frozen=True)
class FailedMcpServer:
    """One ``failedMcpServers`` entry: the server and the CLI's ``errorCode`` (None when absent)."""

    name: str
    error_code: str | None


@dataclass(frozen=True)
class McpConnectReport:
    """Whether this process's MCP connect outcome is known yet, and which required servers failed."""

    settled: bool
    failed_required: tuple[FailedMcpServer, ...] = ()

    def __post_init__(self) -> None:
        if self.failed_required and not self.settled:
            raise ValueError(
                f'McpConnectReport: failed_required {self.failed_required!r} '
                f'requires settled=True, got settled={self.settled}'
            )


def delta_attachment(record: object) -> Mapping[str, object] | None:
    """*record*'s attachment when it is a deferred_tools_delta attachment record, else None."""
    if not isinstance(record, Mapping) or record.get('type') != 'attachment':
        return None
    attachment = record.get('attachment')
    if not isinstance(attachment, Mapping) or attachment.get('type') != DEFERRED_TOOLS_DELTA:
        return None
    return attachment


def _failed_servers(attachment: Mapping[str, object]) -> list[FailedMcpServer]:
    entries = attachment.get('failedMcpServers')
    if not isinstance(entries, list):
        return []
    failed: list[FailedMcpServer] = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        name = entry.get('name')
        if not isinstance(name, str) or not name:
            continue
        code = entry.get('errorCode')
        failed.append(FailedMcpServer(name, code if isinstance(code, str) else None))
    return failed


def mcp_connect_report(
    records: Iterable[object],
    *,
    required: frozenset[str],
    since: datetime,
) -> McpConnectReport:
    """The MCP connect outcome of the process spawned at *since*, judged on *required* servers only.

    Only records with a tz-aware ``timestamp`` at or after *since* count. The
    latest such delta settles the outcome, failing the *required* servers it
    lists in ``failedMcpServers``; without one, an assistant record of this
    process settles it with no failure.
    """
    if since.tzinfo is None:
        raise ValueError(f'mcp_connect_report: since must be timezone-aware, got {since}')
    latest: Mapping[str, object] | None = None
    answered = False
    for record in records:
        if not isinstance(record, Mapping):
            continue
        stamped_at = aware_timestamp(record.get('timestamp'))
        if stamped_at is None or stamped_at < since:
            continue
        attachment = delta_attachment(record)
        if attachment is not None:
            latest = attachment
        elif record.get('type') == 'assistant':
            answered = True
    if latest is None:
        return McpConnectReport(settled=answered)
    by_name = {server.name: server for server in _failed_servers(latest) if server.name in required}
    return McpConnectReport(settled=True, failed_required=tuple(by_name[name] for name in sorted(by_name)))


def latest_failed_servers(records: Iterable[object]) -> dict[str, str | None]:
    """Across every delta in order, the latest ``errorCode`` each failed server was reported with."""
    codes: dict[str, str | None] = {}
    for record in records:
        attachment = delta_attachment(record)
        if attachment is not None:
            for server in _failed_servers(attachment):
                codes[server.name] = server.error_code
    return codes
