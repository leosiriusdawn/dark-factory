"""The six caller-identity-reading tools over real HTTP (S2 ε, C6, rows 18/18a/18b).

PRD ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε: every
ladder tool that reads the caller headers parses them once, through
``escalation.models.parse_caller_identity``, so a malformed capability header
is refused identically everywhere (``bad_capability_header``, nothing
written). ``promote_to_l2`` authorises identity first; a levels header without
an identity whose ceiling lacks level 2 is ``level_forbidden``.

Every tool stamps the caller's channel (``filed_via`` / ``resolved_via``), an
UNIDENTIFIED authority-bearing call succeeds but carries the self-explaining
``identity_warning`` text, logs one WARNING line (row 18a, warn only until ο)
and is recorded in the ``unidentified_acts`` of the record it changed (task
15754), and a human identity's own ``resolved_by`` argument is kept as
``resolver_detail`` (row 18b, D11).

The pure half (the parse, the record fields, the store and door stamps) lives
in ``test_caller_identity.py``, the one module exempt from the header-name AST
scan. This module is not exempt: header names reach the wire only through
``_escalation_http.escalation_http_call``'s ``levels=`` / ``identity=`` /
``headers=``.
"""

from __future__ import annotations

import logging
import subprocess
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from _escalation_http import escalation_http_call
from _escalation_seed import seed_escalation
from _filing_tools import call_info
from _resolve_issue_call import call_resolve_issue
from df_pytest_child_env import workspace_child_env
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV
from shared.testing_own_time import run_on_own_time

from escalation.authority import (
    EXECUTOR_IDENTITY,
    ClassSwitch,
    IdentityRequired,
    watcher_connection_headers,
)
from escalation.classify import SeatTier, classify_resolver_tier, resolver_tier
from escalation.models import LEVELS_HEADER, CallerChannel, Escalation
from escalation.policy_state import set_class_state
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Harness: the shared ``serve_escalation_mcp_module`` fixture (conftest.py)
# serves one real escalation MCP server over HTTP for this module, with
# ``startup_sweep=False`` so seeded files stay where they were written. Every
# test shares the ONE queue, so each seeds under its own task_id. ``_seed``
# delegates to ``_escalation_seed.seed_escalation`` with this module's own
# default summary. Header names reach the wire only through
# ``_escalation_http.escalation_http_call``.
# ---------------------------------------------------------------------------


@pytest.fixture(scope='module')
def http_server(
    tmp_path_factory: pytest.TempPathFactory,
    serve_escalation_mcp_module,
) -> Iterator[tuple[str, EscalationQueue]]:
    """``(base_url, queue)`` of a real escalation server served over HTTP for this module."""
    queue_dir = tmp_path_factory.mktemp('esc_caller_identity')
    base_url, _port, queue = serve_escalation_mcp_module(queue_dir, startup_sweep=False)
    yield base_url, queue


def _seed(queue: EscalationQueue, *, level: int, task_id: str, **kw: Any) -> Escalation:
    """Delegates to ``seed_escalation`` with this module's default summary."""
    kw.setdefault('summary', 'caller-identity test escalation')
    return seed_escalation(queue, level=level, task_id=task_id, **kw)


def _promote_kwargs(task_id: str, member_ids: list[str], root_cause: str) -> dict[str, Any]:
    return {
        'task_id': task_id, 'agent_role': 'escalation-watcher-auto',
        'member_ids': member_ids, 'root_cause': root_cause, 'evidence': 'e',
        'options': ['A', 'B'], 'summary': 'cluster',
    }


# ---------------------------------------------------------------------------
# A malformed capability header is refused identically by every reading tool.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _MalformedCase:
    tool: str
    level: int
    call_kwargs: Callable[[Escalation, str], dict[str, Any]]
    identity: str | None = None


_MALFORMED_CASES = (
    _MalformedCase(
        'resolve_issue', 1,
        lambda esc, _rc: {'escalation_id': esc.id, 'resolution': 'x', 'action': 'close_only'},
    ),
    _MalformedCase(
        'promote_to_l2', 1,
        lambda esc, rc: _promote_kwargs(f'{esc.task_id}-cluster', [esc.id], rc),
    ),
    _MalformedCase(
        'stamp_triage', 1,
        lambda esc, _rc: {'escalation_id': esc.id, 'triaged_by': 'probe'},
    ),
    _MalformedCase(
        'claim_policy_class', 1,
        lambda esc, _rc: {'escalation_id': esc.id, 'policy_class': 'found_on_main'},
        identity=EXECUTOR_IDENTITY,
    ),
    _MalformedCase(
        'amend_escalation', 1,
        lambda esc, _rc: {'escalation_id': esc.id, 'summary': 'x'},
    ),
    _MalformedCase(
        'declare_pin', 1,
        lambda esc, _rc: {'escalation_id': esc.id, 'declared_by': ['probe']},
    ),
)


@pytest.mark.asyncio
@pytest.mark.parametrize('case', _MALFORMED_CASES, ids=lambda case: case.tool)
async def test_a_malformed_levels_header_is_refused_by_every_reading_tool(
    http_server: tuple[str, EscalationQueue], case: _MalformedCase,
) -> None:
    base_url, queue = http_server
    esc = _seed(queue, level=case.level, task_id=f'task-malformed-{case.tool}')
    root_cause = f'rc-malformed-{case.tool}'
    before = queue.get(esc.id)
    assert before is not None

    result = await escalation_http_call(
        base_url, case.tool, levels='0,,1', identity=case.identity,
        **case.call_kwargs(esc, root_cause),
    )

    assert result.get('code') == 'bad_capability_header', result
    assert LEVELS_HEADER in result.get('error', ''), result
    after = queue.get(esc.id)
    assert after is not None
    assert after.to_dict() == before.to_dict(), 'a refused call must write nothing'
    assert queue.find_pending_l2_by_root_cause(root_cause) is None


# ---------------------------------------------------------------------------
# promote_to_l2 authorises identity first (row 18).
# ---------------------------------------------------------------------------


class TestPromoteIdentityOverHttp:
    @pytest.mark.asyncio
    async def test_the_watcher_connection_mints_an_l2(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        """The auto-watcher's own L1→L2 path: identity first, its {0,1} ceiling not asked."""
        base_url, queue = http_server
        member = _seed(queue, level=1, task_id='task-promote-watcher')
        result = await escalation_http_call(
            base_url, 'promote_to_l2', headers=watcher_connection_headers(),
            **_promote_kwargs('task-promote-watcher-cluster', [member.id], 'rc-promote-watcher'),
        )
        assert result.get('status') == 'created', result

    @pytest.mark.asyncio
    async def test_a_human_identity_mints_an_l2(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        member = _seed(queue, level=1, task_id='task-promote-human')
        result = await escalation_http_call(
            base_url, 'promote_to_l2', identity='interactive',
            **_promote_kwargs('task-promote-human-cluster', [member.id], 'rc-promote-human'),
        )
        assert result.get('status') == 'created', result

    @pytest.mark.asyncio
    async def test_levels_without_identity_lacking_level_2_are_level_forbidden(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        member = _seed(queue, level=1, task_id='task-promote-levels-only')
        root_cause = 'rc-promote-levels-only'
        result = await escalation_http_call(
            base_url, 'promote_to_l2', levels='0,1',
            **_promote_kwargs('task-promote-levels-only-cluster', [member.id], root_cause),
        )
        assert result.get('code') == 'level_forbidden', result
        assert result.get('gate') == 'promote_identity', result
        assert queue.find_pending_l2_by_root_cause(root_cause) is None

    @pytest.mark.asyncio
    async def test_a_header_less_connection_mints_an_l2(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        """Admitted and warned (S2 ε) until ο refuses an unidentified promote."""
        base_url, queue = http_server
        member = _seed(queue, level=1, task_id='task-promote-headerless')
        result = await escalation_http_call(
            base_url, 'promote_to_l2',
            **_promote_kwargs('task-promote-headerless-cluster', [member.id], 'rc-promote-headerless'),
        )
        assert result.get('status') == 'created', result


@pytest.mark.asyncio
async def test_an_empty_identity_header_counts_as_none(
    http_server: tuple[str, EscalationQueue],
) -> None:
    """Row 18: an empty identity header is no identity, so the tool arg attributes the triage."""
    base_url, queue = http_server
    esc = _seed(queue, level=1, task_id='task-empty-identity')
    result = await escalation_http_call(
        base_url, 'stamp_triage', identity='',
        escalation_id=esc.id, triaged_by='from-tool-arg',
    )
    assert 'error' not in result, result
    assert result['triaged_by'] == 'from-tool-arg'


# ---------------------------------------------------------------------------
# The channel stamp, the identity warning and D11 attribution (rows 18, 18a, 18b).
# ---------------------------------------------------------------------------


def _pinned(tool: str, action: str | None, level: int | None) -> str:
    """The identity text an UNIDENTIFIED authority-bearing success carries (step-3 pins its words)."""
    return IdentityRequired(tool, action, level).message()


def _unidentified_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The WARNING messages that name an unidentified connection's authority-bearing act."""
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.WARNING and 'unidentified connection' in record.getMessage()
    ]


class TestUnidentifiedAuthorityBearingCallsAreWarned:
    @pytest.mark.asyncio
    async def test_a_header_less_close_succeeds_warned_stamped_and_logged_once(
        self, http_server: tuple[str, EscalationQueue], caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The user-observable signal: the call succeeds and explains the fix."""
        base_url, queue = http_server
        esc = _seed(queue, level=0, task_id='task-warn-close')
        with caplog.at_level(logging.WARNING):
            result = await escalation_http_call(
                base_url, 'resolve_issue',
                escalation_id=esc.id, resolution='done', action='close_only',
                resolved_by='steward',
            )
        assert 'error' not in result and 'code' not in result, result
        assert result['identity_warning'] == _pinned('resolve_issue', 'close_only', 0)
        archived = queue.get(esc.id)
        assert archived is not None
        assert archived.status == 'dismissed'
        assert archived.resolved_via is CallerChannel.UNIDENTIFIED
        naming = [
            record for record in caplog.records
            if record.levelno == logging.WARNING
            and 'resolve_issue' in record.getMessage() and 'close_only' in record.getMessage()
        ]
        assert len(naming) == 1, [record.getMessage() for record in naming]

    @pytest.mark.asyncio
    async def test_a_header_less_park_is_warned_and_stamped(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=1, task_id='task-warn-park')
        result = await escalation_http_call(
            base_url, 'resolve_issue',
            escalation_id=esc.id, resolution='parked for a human', action='park',
        )
        assert 'error' not in result and 'code' not in result, result
        assert result['identity_warning'] == _pinned('resolve_issue', 'park', 1)
        parked = queue.get(esc.id)
        assert parked is not None
        assert parked.status == 'pending'
        assert parked.resolved_via is CallerChannel.UNIDENTIFIED

    @pytest.mark.asyncio
    async def test_a_header_less_promote_is_warned_and_the_l2_stamped(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        member = _seed(queue, level=1, task_id='task-warn-promote')
        result = await escalation_http_call(
            base_url, 'promote_to_l2',
            **_promote_kwargs('task-warn-promote-cluster', [member.id], 'rc-warn-promote'),
        )
        assert result.get('status') == 'created', result
        assert result['identity_warning'] == _pinned('promote_to_l2', None, 2)
        l2 = queue.get(result['id'])
        assert l2 is not None
        assert l2.resolved_via is CallerChannel.UNIDENTIFIED
        assert l2.filed_via is CallerChannel.UNIDENTIFIED

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('tool', 'call_kwargs'),
        [
            ('stamp_triage', lambda esc: {'escalation_id': esc.id, 'triaged_by': 'probe'}),
            ('amend_escalation', lambda esc: {'escalation_id': esc.id, 'summary': 'new framing'}),
            ('declare_pin', lambda esc: {'escalation_id': esc.id, 'declared_by': ['probe']}),
        ],
        ids=['stamp_triage', 'amend_escalation', 'declare_pin'],
    )
    async def test_a_header_less_annotation_is_warned(
        self, http_server: tuple[str, EscalationQueue],
        tool: str, call_kwargs: Callable[[Escalation], dict[str, Any]],
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=1, task_id=f'task-warn-{tool}')
        result = await escalation_http_call(base_url, tool, **call_kwargs(esc))
        assert 'error' not in result and 'code' not in result, result
        assert result['identity_warning'] == _pinned(tool, None, esc.level)

    @pytest.mark.asyncio
    async def test_a_header_less_claim_is_refused_and_not_warned(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        """A refusal for another reason carries its own message, never the identity text."""
        base_url, queue = http_server
        esc = _seed(queue, level=1, task_id='task-warn-claim')
        result = await escalation_http_call(
            base_url, 'claim_policy_class', escalation_id=esc.id, policy_class='found_on_main',
        )
        assert result.get('code') == 'level_forbidden', result
        assert 'identity_warning' not in result

    @pytest.mark.asyncio
    async def test_filings_are_stamped_with_their_channel_and_never_warned(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        unidentified = await escalation_http_call(
            base_url, 'escalate_info',
            task_id='task-filed-unidentified', agent_role='implementer',
            category='design_concern', summary='a header-less observation',
        )
        assert 'error' not in unidentified, unidentified
        assert 'identity_warning' not in unidentified
        record = queue.get(unidentified['id'])
        assert record is not None
        assert record.filed_via is CallerChannel.UNIDENTIFIED

        identified = await escalation_http_call(
            base_url, 'escalate_info', identity='interactive',
            task_id='task-filed-identified', agent_role='implementer',
            category='design_concern', summary='an identified observation',
        )
        assert 'error' not in identified, identified
        record = queue.get(identified['id'])
        assert record is not None
        assert record.filed_via is CallerChannel.IDENTIFIED

    @pytest.mark.asyncio
    async def test_an_identified_resolve_is_stamped_and_not_warned(
        self, http_server: tuple[str, EscalationQueue], caplog: pytest.LogCaptureFixture,
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=0, task_id='task-identified-close')
        with caplog.at_level(logging.WARNING):
            result = await escalation_http_call(
                base_url, 'resolve_issue', identity='interactive',
                escalation_id=esc.id, resolution='done', action='close_only',
            )
        assert 'error' not in result and 'code' not in result, result
        assert 'identity_warning' not in result
        archived = queue.get(esc.id)
        assert archived is not None
        assert archived.resolved_via is CallerChannel.IDENTIFIED
        assert not [
            record for record in caplog.records
            if record.levelno == logging.WARNING and 'resolve_issue' in record.getMessage()
        ]


# ---------------------------------------------------------------------------
# Every successful header-less act is recorded on the record it changed (task 15754).
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _ActCase:
    """One authority-bearing call that succeeds header-less, over a record seeded at *seed_level*.

    *act_level* is the level the act states; *after* is the status and level of
    the record the answer names, once the call has returned.
    """

    tool: str
    action: str | None
    seed_level: int
    act_level: int
    after: tuple[str, int]
    call_kwargs: Callable[[Escalation], dict[str, Any]]

    @property
    def name(self) -> str:
        return self.action or self.tool

    @property
    def act(self) -> tuple[str, str | None, int]:
        return (self.tool, self.action, self.act_level)

    async def call(self, base_url: str, esc: Escalation, *, identity: str | None = None) -> dict[str, Any]:
        """The answer to this case's call on *esc*, which must be a success."""
        result = await escalation_http_call(
            base_url, self.tool, identity=identity, **self.call_kwargs(esc),
        )
        assert 'error' not in result and 'code' not in result, result
        return result


_STAMP_TRIAGE = _ActCase(
    'stamp_triage', None, 1, 1, ('pending', 1),
    lambda esc: {'escalation_id': esc.id, 'triaged_by': 'probe'},
)
_AMEND = _ActCase(
    'amend_escalation', None, 1, 1, ('pending', 1),
    lambda esc: {'escalation_id': esc.id, 'summary': 'new framing'},
)
_DECLARE_PIN = _ActCase(
    'declare_pin', None, 1, 1, ('pending', 1),
    lambda esc: {'escalation_id': esc.id, 'declared_by': ['probe']},
)
_CLOSE = _ActCase(
    'resolve_issue', 'close_only', 0, 0, ('dismissed', 0),
    lambda esc: {'escalation_id': esc.id, 'resolution': 'done', 'action': 'close_only'},
)
_PARK = _ActCase(
    'resolve_issue', 'park', 1, 1, ('pending', 2),
    lambda esc: {'escalation_id': esc.id, 'resolution': 'for a human', 'action': 'park'},
)
_PROMOTE = _ActCase(
    'promote_to_l2', None, 1, 2, ('pending', 2),
    lambda esc: _promote_kwargs(f'{esc.task_id}-cluster', [esc.id], f'rc-{esc.task_id}'),
)
_ACT_CASES = (_STAMP_TRIAGE, _AMEND, _DECLARE_PIN, _CLOSE, _PARK, _PROMOTE)

_CLAIMED_CLASS = 'landing_provenance'


def _seed_claimable(queue: EscalationQueue, task_id: str) -> Escalation:
    """A record the executor may claim for ``_CLAIMED_CLASS``, whose switch is live on *queue*."""
    set_class_state(queue.queue_dir, _CLAIMED_CLASS, ClassSwitch.LIVE)
    return _seed(queue, level=2, task_id=task_id, category='provenance_unattributed')


def _stored(queue: EscalationQueue, escalation_id: str) -> Escalation:
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    return record


def _acts(queue: EscalationQueue, escalation_id: str) -> list[tuple[str, str | None, int | None]]:
    """The stored record's acts as ``(tool, action, level)``, each ``at`` checked for its offset."""
    acts = _stored(queue, escalation_id).unidentified_acts
    for act in acts:
        assert datetime.fromisoformat(act['at']).utcoffset() is not None, act
    return [(act['tool'], act['action'], act['level']) for act in acts]


class TestUnidentifiedActsAreRecorded:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('case', _ACT_CASES, ids=lambda case: case.name)
    async def test_a_header_less_act_is_recorded_once_on_the_record_it_changed(
        self, http_server: tuple[str, EscalationQueue], case: _ActCase,
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=case.seed_level, task_id=f'task-act-{case.name}')
        result = await case.call(base_url, esc)
        assert 'identity_act_unrecorded' not in result, result
        assert _acts(queue, result['id']) == [case.act]
        record = _stored(queue, result['id'])
        assert (record.status, record.level) == case.after
        if result['id'] != esc.id:
            assert _acts(queue, esc.id) == [], 'a promote acts on the L2, not on its member'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('case', 'repeat_answer'),
        [
            (_AMEND, {'no_op_reason': 'repeat_framing'}),
            (_CLOSE, {'late_resolution_captured': False}),
            (_PROMOTE, {'status': 'updated', 'amendment_recorded': False}),
        ],
        ids=['amend_escalation', 'close_only', 'promote_to_l2'],
    )
    async def test_a_repeat_that_changes_nothing_is_a_second_act(
        self, http_server: tuple[str, EscalationQueue], case: _ActCase, repeat_answer: dict[str, Any],
    ) -> None:
        """The repeat succeeded and was warned, so the identity denial would refuse it."""
        base_url, queue = http_server
        esc = _seed(queue, level=case.seed_level, task_id=f'task-repeat-{case.name}')
        first = await case.call(base_url, esc)
        second = await case.call(base_url, esc)
        assert second['id'] == first['id']
        assert {key: second.get(key) for key in repeat_answer} == repeat_answer, second
        assert _acts(queue, first['id']) == [case.act, case.act]

    @pytest.mark.asyncio
    async def test_a_cascading_close_is_one_act_on_the_head(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        members = [
            _seed(queue, level=1, task_id=f'task-act-cascade-{index}') for index in range(2)
        ]
        head = _seed(
            queue, level=2, task_id='task-act-cascade', members=[member.id for member in members],
        )
        result = await escalation_http_call(
            base_url, 'resolve_issue', escalation_id=head.id, resolution='done',
            action='close_only', resolution_class='benign',
        )
        assert 'error' not in result and 'code' not in result, result
        assert _acts(queue, head.id) == [('resolve_issue', 'close_only', 2)]
        for member in members:
            assert _stored(queue, member.id).status == 'dismissed', member.id
            assert _acts(queue, member.id) == [], member.id

    @pytest.mark.asyncio
    async def test_a_header_less_claim_or_release_is_refused_and_leaves_no_act(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        esc = _seed_claimable(queue, 'task-act-policy-class')
        unclaimed = _stored(queue, esc.id).to_dict()

        claim = await escalation_http_call(
            base_url, 'claim_policy_class', escalation_id=esc.id, policy_class=_CLAIMED_CLASS,
        )
        assert claim.get('code') == 'level_forbidden', claim
        assert _stored(queue, esc.id).to_dict() == unclaimed

        claimed = await escalation_http_call(
            base_url, 'claim_policy_class', identity=EXECUTOR_IDENTITY,
            escalation_id=esc.id, policy_class=_CLAIMED_CLASS,
        )
        assert claimed.get('claimed_by') == EXECUTOR_IDENTITY, claimed
        release = await escalation_http_call(
            base_url, 'release_policy_class', escalation_id=esc.id,
        )
        assert release.get('code') == 'level_forbidden', release
        record = _stored(queue, esc.id)
        assert record.claimed_by == EXECUTOR_IDENTITY
        assert record.claimed_at == claimed['claimed_at']
        assert record.policy_class == _CLAIMED_CLASS
        assert _acts(queue, esc.id) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('case', _ACT_CASES, ids=lambda case: case.name)
    async def test_an_identified_act_is_not_recorded(
        self, http_server: tuple[str, EscalationQueue], case: _ActCase,
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=case.seed_level, task_id=f'task-identified-act-{case.name}')
        result = await case.call(base_url, esc, identity='interactive')
        record = _stored(queue, result['id'])
        assert (record.status, record.level) == case.after, 'the act itself was applied'
        assert _acts(queue, result['id']) == []

    @pytest.mark.asyncio
    async def test_an_executors_claim_and_release_are_not_recorded(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        esc = _seed_claimable(queue, 'task-identified-act-policy-class')
        claimed = await escalation_http_call(
            base_url, 'claim_policy_class', identity=EXECUTOR_IDENTITY,
            escalation_id=esc.id, policy_class=_CLAIMED_CLASS,
        )
        assert claimed.get('claimed_by') == EXECUTOR_IDENTITY, claimed
        released = await escalation_http_call(
            base_url, 'release_policy_class', identity=EXECUTOR_IDENTITY, escalation_id=esc.id,
        )
        assert 'error' not in released and released['claimed_by'] is None, released
        assert _acts(queue, esc.id) == []


_CHECK_SCRIPT = (
    Path(__file__).resolve().parents[2] / 'scripts' / 'check_unidentified_escalation_actions.py'
)

#: The check's own time to scan one test queue; a loaded host cannot expire it.
_CHECK_BUDGET_S = 120.0


def _run_check(queue_dir: Path) -> subprocess.CompletedProcess[str]:
    """ξ's predicate, run as the deterministic gate runs it, over *queue_dir* alone."""
    return run_on_own_time(
        [sys.executable, str(_CHECK_SCRIPT), '--window-secs', '3600', '--queue-dir', str(queue_dir)],
        budget=_CHECK_BUDGET_S,
        env={**workspace_child_env(), KNOWN_PROJECT_ROOTS_ENV: ''},
    )


async def _claim_and_release(
    base_url: str, queue: EscalationQueue, *, identity: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    esc = _seed_claimable(queue, 'task-check-policy-class')
    claim = await escalation_http_call(
        base_url, 'claim_policy_class', identity=identity,
        escalation_id=esc.id, policy_class=_CLAIMED_CLASS,
    )
    release = await escalation_http_call(
        base_url, 'release_policy_class', identity=identity, escalation_id=esc.id,
    )
    return claim, release


@pytest.fixture
def own_server(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue]:
    """``(base_url, queue)`` of a server whose queue only this test writes, so the check sees no other test's acts."""
    base_url, _port, queue = serve_escalation_mcp(tmp_path / 'escalations')
    return base_url, queue


class TestTheCheckReadsWhatTheServerWrites:
    """The user-observable signal: ξ's script lists each act a live server let through."""

    @pytest.mark.asyncio
    async def test_every_header_less_act_is_listed(self, own_server: tuple[str, EscalationQueue]) -> None:
        base_url, queue = own_server
        changed: dict[str, _ActCase] = {}
        for case in _ACT_CASES:
            esc = _seed(queue, level=case.seed_level, task_id=f'task-check-{case.name}')
            changed[(await case.call(base_url, esc))['id']] = case
        for refused in await _claim_and_release(base_url, queue):
            assert refused.get('code') == 'level_forbidden', refused

        completed = _run_check(queue.queue_dir)

        assert completed.returncode == 1, completed.stdout + completed.stderr
        listed = [line.split() for line in completed.stdout.splitlines() if line.startswith('  ')]
        assert sorted(fields[1:] for fields in listed) == sorted(
            [case.tool, f'action={case.action}', f'level={case.act_level}', f'record={record_id}']
            for record_id, case in changed.items()
        )

    @pytest.mark.asyncio
    async def test_identified_acts_leave_the_check_green(self, own_server: tuple[str, EscalationQueue]) -> None:
        base_url, queue = own_server
        for case in _ACT_CASES:
            esc = _seed(queue, level=case.seed_level, task_id=f'task-check-{case.name}')
            await case.call(base_url, esc, identity='interactive')
        for answer in await _claim_and_release(base_url, queue, identity=EXECUTOR_IDENTITY):
            assert 'error' not in answer, answer

        completed = _run_check(queue.queue_dir)

        assert completed.returncode == 0, completed.stdout + completed.stderr


class TestInProcessCallsAreInProcess:
    @pytest.mark.asyncio
    async def test_an_in_process_resolve_is_in_process_and_not_warned(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = EscalationQueue(tmp_path)
        server = create_server(queue, startup_sweep=False)
        esc = _seed(queue, level=0, task_id='task-in-process-close')
        with caplog.at_level(logging.WARNING):
            result = await call_resolve_issue(
                server, escalation_id=esc.id, resolution='done', action='close_only',
            )
        assert 'error' not in result and 'code' not in result, result
        assert 'identity_warning' not in result
        archived = queue.get(esc.id)
        assert archived is not None
        assert archived.resolved_via is CallerChannel.IN_PROCESS
        assert not _unidentified_warnings(caplog)

    @pytest.mark.asyncio
    async def test_an_in_process_filing_is_in_process(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path)
        server = create_server(queue, startup_sweep=False)
        result = await call_info(
            server, task_id='task-in-process-filing', agent_role='implementer',
            category='design_concern', summary='an in-process observation',
        )
        assert 'error' not in result, result
        record = queue.get(result['id'])
        assert record is not None
        assert record.filed_via is CallerChannel.IN_PROCESS


class TestHumanIdentityKeepsItsClaimAsDetail:
    """Row 18b (D11): the header names the channel; a human channel keeps who acted on it."""

    @pytest.mark.asyncio
    async def test_a_human_identity_keeps_a_differing_resolved_by_as_detail(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=1, task_id='task-d11-human')
        result = await escalation_http_call(
            base_url, 'resolve_issue', identity='interactive',
            escalation_id=esc.id, resolution='done', action='close_only',
            resolved_by='claude-team-7174-carry',
        )
        assert 'error' not in result and 'code' not in result, result
        archived = queue.get(esc.id)
        assert archived is not None
        assert archived.resolved_by == 'interactive'
        assert archived.resolver_detail == 'claude-team-7174-carry'
        assert classify_resolver_tier(archived.resolved_by) is SeatTier.HUMAN
        assert resolver_tier(archived) == 'attended-seat'

    @pytest.mark.asyncio
    async def test_a_non_human_identity_drops_the_claim(
        self, http_server: tuple[str, EscalationQueue],
    ) -> None:
        base_url, queue = http_server
        esc = _seed(queue, level=1, task_id='task-d11-steward')
        result = await escalation_http_call(
            base_url, 'resolve_issue', identity='claude-task-9-steward',
            escalation_id=esc.id, resolution='done', action='close_only',
            resolved_by='claude-team-7174-carry',
        )
        assert 'error' not in result and 'code' not in result, result
        archived = queue.get(esc.id)
        assert archived is not None
        assert archived.resolved_by == 'claude-task-9-steward'
        assert archived.resolver_detail is None
        assert classify_resolver_tier(archived.resolved_by) is SeatTier.STEWARD
