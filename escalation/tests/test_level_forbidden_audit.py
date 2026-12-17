"""Every level_forbidden refusal is visible: a WARNING with a per-tool running count (task 3986)."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _escalation_seed import seed_escalation
from _filing_tools import call_promote
from _resolve_issue_call import call_resolve_issue

from escalation import server as escalation_server
from escalation.authority import PROMOTE_ALLOWED
from escalation.level_forbidden_audit import LevelForbiddenAudit
from escalation.queue import EscalationQueue
from escalation.server import create_server

_AUDIT_LOGGER = 'escalation.level_forbidden_audit'


def _audit_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == _AUDIT_LOGGER and r.levelno == logging.WARNING
    ]


class TestObserve:
    def test_level_forbidden_is_logged_with_a_running_count(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        audit = LevelForbiddenAudit()
        response = {'error': 'connection not permitted', 'code': 'level_forbidden'}
        caplog.set_level(logging.WARNING, logger=_AUDIT_LOGGER)

        first = audit.observe(
            response, tool='resolve_issue', identity='watcher', escalation_id='esc-1-1',
        )
        audit.observe(
            response, tool='resolve_issue', identity='watcher', escalation_id='esc-1-1',
        )

        assert first is response
        messages = _audit_messages(caplog)
        assert len(messages) == 2
        for message in messages:
            assert 'resolve_issue' in message
            assert "'watcher'" in message
            assert 'esc-1-1' in message
            assert 'connection not permitted' in message
        assert '(1 this process)' in messages[0]
        assert '(2 this process)' in messages[1]

    @pytest.mark.parametrize('response', [
        {'error': 'no TaskEffect', 'code': 'illegal_transition'},
        {'error': 'not found'},
        {'id': 'esc-1-1', 'status': 'resolved'},
    ])
    def test_any_other_response_is_neither_logged_nor_counted(
        self, response: dict, caplog: pytest.LogCaptureFixture,
    ) -> None:
        audit = LevelForbiddenAudit()
        caplog.set_level(logging.WARNING, logger=_AUDIT_LOGGER)

        returned = audit.observe(
            response, tool='resolve_issue', identity=None, escalation_id='esc-1-1',
        )
        audit.observe(
            {'error': 'x', 'code': 'level_forbidden'},
            tool='resolve_issue', identity=None, escalation_id='esc-1-1',
        )

        assert returned is response
        messages = _audit_messages(caplog)
        assert len(messages) == 1
        assert '(1 this process)' in messages[0]


class TestServerAppliesTheAudit:
    @pytest.mark.asyncio
    async def test_refused_resolve_issue_is_audited(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        server = create_server(queue)
        esc = seed_escalation(queue, level=2, task_id='3986')
        monkeypatch.setattr(
            escalation_server, 'get_http_headers', lambda: {'x-escalation-levels': '0,1'},
        )
        caplog.set_level(logging.WARNING, logger=_AUDIT_LOGGER)

        results = [
            await call_resolve_issue(
                server, escalation_id=esc.id, resolution='bulk close', action='close_only',
            )
            for _ in range(2)
        ]

        assert [r.get('code') for r in results] == ['level_forbidden', 'level_forbidden']
        messages = _audit_messages(caplog)
        assert len(messages) == 2
        for message in messages:
            assert 'resolve_issue' in message
            assert esc.id in message
        assert '(1 this process)' in messages[0]
        assert '(2 this process)' in messages[1]

    @pytest.mark.asyncio
    async def test_refused_promote_to_l2_is_audited(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        intruder = 'not-a-promoter'
        assert intruder not in PROMOTE_ALLOWED
        queue = EscalationQueue(tmp_path / 'esc')
        server = create_server(queue)
        member = seed_escalation(queue, level=1, task_id='3986', category='design_concern')
        monkeypatch.setattr(
            escalation_server, 'get_http_headers',
            lambda: {'x-escalation-identity': intruder},
        )
        caplog.set_level(logging.WARNING, logger=_AUDIT_LOGGER)

        result = await call_promote(
            server,
            task_id='3986',
            agent_role='escalation-watcher-auto',
            member_ids=[member.id],
            root_cause='one cause',
            evidence='e',
            options=['A: fix'],
            summary='cluster',
        )

        assert result.get('code') == 'level_forbidden', result
        messages = _audit_messages(caplog)
        assert len(messages) == 1
        assert 'promote_to_l2' in messages[0]
        assert repr(intruder) in messages[0]
