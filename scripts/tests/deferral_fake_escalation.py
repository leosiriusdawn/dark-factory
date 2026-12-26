"""An escalation MCP server's ``get_escalation``, for the deferral census's suites.

A plain module, the ``deferral_fake_fused_memory`` convention: conftest appends
this directory to ``sys.path``, so the test files import it by bare name.
``FakeEscalation.answer`` is a ``shared.testing_mcp_stub`` tool handler, so a
test serves a fake with ``StubMcpServer(stateful=False, tools=fake.answer)``.

Its not-found answer is the escalation server's own text
(``escalation/src/escalation/server.py::get_escalation``).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class FakeEscalation:
    """*records* maps an escalation id to its status; with ``unreadable`` set every call
    answers an error that is not the not-found one."""

    def __init__(self, records: Mapping[str, str]) -> None:
        self.records = dict(records)
        self.unreadable = False
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def answer(self, tool: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
        self.calls.append((tool, dict(arguments)))
        if tool != 'get_escalation':
            raise LookupError(f'the fake escalation server has no tool {tool}')
        if self.unreadable:
            return {'error': 'queue unreadable: permission denied'}
        escalation_id = arguments['escalation_id']
        status = self.records.get(escalation_id)
        if status is None:
            return {'error': f'Escalation {escalation_id} not found'}
        return {
            'id': escalation_id,
            'task_id': escalation_id.split('-')[1],
            'status': status,
            'summary': f'question {escalation_id}',
            'level': 2,
        }
