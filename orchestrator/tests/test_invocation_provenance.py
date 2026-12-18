"""The resume and charter provenance an agent invocation's events carry (task 3986)."""

from __future__ import annotations

from shared.cli_result import AgentResult

from orchestrator.event_store import EventType
from orchestrator.invocation_provenance import cap_hit_resume_data, invocation_provenance_data


def test_provenance_reports_the_returned_attempt():
    result = AgentResult(
        success=True,
        output='',
        session_id='s-1',
        resumed=True,
        sysprompt_sha='ab' * 32,
        permission_denied_tools=('Edit', 'Bash', 'Edit'),
    )

    assert invocation_provenance_data(result) == {
        'resumed': True,
        'session_id': 's-1',
        'sysprompt_sha': 'ab' * 32,
        'permission_denials': {'Edit': 2, 'Bash': 1},
    }


def test_every_provenance_key_is_present_when_nothing_was_recorded():
    assert invocation_provenance_data(AgentResult(success=True, output='')) == {
        'resumed': False,
        'session_id': None,
        'sysprompt_sha': None,
        'permission_denials': {},
    }


def test_no_dispatched_cap_hit_resume_emits_nothing():
    assert cap_hit_resume_data(role='implementer', session_ids=()) is None


def test_cap_hit_resume_payload_names_each_resumed_session():
    assert cap_hit_resume_data(role='steward', session_ids=('a', 'b')) == {
        'role': 'steward',
        'session_ids': ['a', 'b'],
        'count': 2,
    }


def test_cap_hit_resume_event_type_value():
    assert EventType.cap_hit_resume.value == 'cap_hit_resume'
