"""The six caller-identity-reading tools over real HTTP (S2 ε, C6, rows 18/18a/18b).

PRD ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε: every
ladder tool that reads the caller headers parses them once, through
``escalation.models.parse_caller_identity``, so a malformed capability header
is refused identically everywhere (``bad_capability_header``, nothing
written). ``promote_to_l2`` authorises identity first; a levels header without
an identity whose ceiling lacks level 2 is ``level_forbidden``.

The pure half (the parse, the record fields, the store and door stamps) lives
in ``test_caller_identity.py``, the one module exempt from the header-name AST
scan. This module is not exempt: header names reach the wire only through
``_escalation_http.escalation_http_call``'s ``levels=`` / ``identity=`` /
``headers=``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import pytest
from _escalation_http import escalation_http_call
from _escalation_seed import seed_escalation

from escalation.authority import EXECUTOR_IDENTITY, watcher_connection_headers
from escalation.models import LEVELS_HEADER, Escalation
from escalation.queue import EscalationQueue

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
