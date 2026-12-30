"""Contract tests for the shared escalation HTTP call helper (``_escalation_http``).

``_escalation_http`` is the SINGLE call site of the ``LEVELS_HEADER`` /
``IDENTITY_HEADER`` capability headers across ``escalation/tests/`` (INV-5; task 3736 deduped the server-lifecycle half into
``conftest.py``, task 4345 this call half). Because every other module reaches
the wire protocol only through it, a silent regression here would flip the
meaning of ~25 capability-guard tests and the C1-C4 status-authority cells at
once while they all stayed green — so the helper gets its own pins.

Two kinds of test live here, and the split is deliberate:

* PURE SEAM (``TestCapabilityHeaders``) — ``capability_headers`` in isolation.
  These pin the ``None``-omits / ``''``-is-sent distinction, which is the half a
  naive ``if levels:`` rewrite silently breaks.
* BEHAVIOURAL WIRING (``TestHeaderReachesServer``) — one end-to-end drive
  through a REAL server, so a ``capability_headers`` that is correct in
  isolation but whose result never reaches the transport cannot pass.

There is deliberately NO ``levels``-forwarding behavioural test here:
``test_capability_guard_http.py`` drives ~25 tests' worth of level scenarios
through this same helper, and ``test_status_authority_gate.py``'s C1-C4 cells
drive the rest. A copy here would reintroduce exactly the lockstep duplication
task 4345 removes.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _escalation_http import capability_headers, escalation_http_call

from escalation.models import IDENTITY_HEADER, LEVELS_HEADER, Escalation

pytestmark = pytest.mark.medium

# The capability header names no test module may spell as a literal (C6): they
# have one home, escalation/src/escalation/models.py. These are the exact
# title-case wire spellings only. The lower-case keys parse_caller_identity
# looks up (fastmcp's get_http_headers folds names) still appear as literals in the
# monkeypatched get_http_headers dicts of test_server.py and
# test_level_forbidden_audit.py; S2's repo-wide C6 scan (task 9760 lineage)
# owns those. A rename of either constant still fails them, so they cannot
# drift silently.
_CAPABILITY_HEADER_NAMES = frozenset({LEVELS_HEADER, IDENTITY_HEADER})

# Modules the C6 scan below skips, as paths relative to ``escalation/tests/``
# (for a top-level module that is just its basename).
#
# The one entry is the single INDEPENDENT pin of the external wire names:
# deployed MCP configs and archived ``resolved_by`` values spell them, so a
# rename must fail loudly there rather than follow the constant. Any other
# module reads the names from ``escalation.models``.
_EXEMPT_MODULES = frozenset({'test_caller_identity.py'})

# ---------------------------------------------------------------------------
# Pure seam: capability_headers
# ---------------------------------------------------------------------------


class TestCapabilityHeaders:
    """``capability_headers`` — the one place the tests build the headers from parts.

    Every assertion below is on RUNTIME BEHAVIOUR (the returned mapping), never
    on the function's source or signature, so the helper stays free to be
    rewritten as long as the wire contract holds.
    """

    def test_no_args_builds_no_headers(self) -> None:
        """A header-less call sends NO capability headers at all.

        Asserted as exact ``== {}`` rather than a falsiness check: the
        header-less path must exercise the server's genuine default-open branch,
        which it would not if either key were present carrying a falsy value.
        """
        assert capability_headers() == {}

    def test_levels_only_omits_identity_key(self) -> None:
        """*levels* alone sends only ``X-Escalation-Levels``."""
        headers = capability_headers(levels='0,1')
        assert headers == {LEVELS_HEADER: '0,1'}
        assert IDENTITY_HEADER not in headers

    def test_identity_only_omits_levels_key(self) -> None:
        """*identity* alone sends only ``X-Escalation-Identity``."""
        headers = capability_headers(identity='agent:auto-watcher')
        assert headers == {IDENTITY_HEADER: 'agent:auto-watcher'}
        assert LEVELS_HEADER not in headers

    def test_both_set_sends_both_verbatim(self) -> None:
        """Both set -> both keys present, both values sent verbatim."""
        assert capability_headers(levels='0,1,2', identity='agent:steward') == {
            LEVELS_HEADER: '0,1,2',
            IDENTITY_HEADER: 'agent:steward',
        }

    @pytest.mark.parametrize(
        ('kwargs', 'expected'),
        [
            ({'levels': ''}, {LEVELS_HEADER: ''}),
            ({'identity': ''}, {IDENTITY_HEADER: ''}),
            ({'levels': '', 'identity': ''}, {
                LEVELS_HEADER: '',
                IDENTITY_HEADER: '',
            }),
        ],
        ids=['levels', 'identity', 'both'],
    )
    def test_empty_string_is_sent_not_omitted(
        self, kwargs: dict[str, str], expected: dict[str, str],
    ) -> None:
        """An explicitly-EMPTY header is a sendable value, distinct from omission.

        This is the other half of the contract and the one most at risk: the
        gate is ``is not None``, so a "tidy-up" to ``if levels:`` would silently
        collapse ``''`` (send an empty header) into ``None`` (send nothing).
        Those are different requests on the wire and the server distinguishes
        them on the levels header: an empty one is malformed
        (``bad_capability_header``) while an omitted one is no restriction.
        Since S2 ε an empty identity header counts as none
        (``escalation.models.parse_caller_identity``).
        """
        assert capability_headers(**kwargs) == expected


@pytest.mark.asyncio
async def test_verbatim_headers_refuse_identity() -> None:
    """``headers=`` is sent verbatim, so mixing it with ``identity=`` is refused.

    The refusal happens before any connection is opened, so no server runs.
    """
    with pytest.raises(ValueError, match='verbatim'):
        await escalation_http_call(
            'http://127.0.0.1:9',
            'stamp_triage',
            headers={IDENTITY_HEADER: 'agent:a'},
            identity='agent:b',
            escalation_id='esc-none',
        )


# ---------------------------------------------------------------------------
# Behavioural wiring: the headers actually reach a running server
# ---------------------------------------------------------------------------


class TestHeaderReachesServer:
    """The built headers reach the transport and are read by a REAL server.

    ``stamp_triage`` is the probe tool specifically because it is UNGATED by
    ``X-Escalation-Levels`` (a triage-ack annotation, not a state transition),
    so identity forwarding is observable here without entangling the level
    gate. Its ``triaged_by`` attribution makes the contract a visible PRODUCT
    OUTCOME rather than a claim about a mock's call args:
    ``server.py::stamp_triage`` reads the identity through ``parse_caller_identity`` and
    overrides *triaged_by* only when an identity is asserted.
    """

    @pytest.fixture
    def seeded(self, tmp_path, serve_escalation_mcp):
        """A running server plus one pending escalation to annotate.

        FUNCTION-scoped (``serve_escalation_mcp``, not the ``_module`` variant),
        per that fixture's own docstring: these tests are function-scoped, so
        the module variant would only defer teardown and misattribute the
        bounded-join hung-thread assert to the module rather than to the test
        that actually hung.
        """
        base_url, _port, queue = serve_escalation_mcp(tmp_path / 'esc')

        def _seed(task_id: str) -> Escalation:
            esc = Escalation(
                id=queue.make_id(task_id),
                task_id=task_id,
                agent_role='implementer',
                level=0,
                severity='blocking',
                category='scope_violation',
                summary='capability-header wiring probe (task 4345)',
            )
            queue.submit(esc)
            return esc

        return base_url, queue, _seed

    @pytest.mark.asyncio
    async def test_identity_header_reaches_server_and_overrides_tool_arg(
        self, seeded,
    ) -> None:
        """``identity='...'`` arrives as a real request header, server-side.

        Proves the built mapping is actually handed to the transport: the
        server can only override the spoofed *triaged_by* arg if it saw the
        header on the wire.
        """
        base_url, queue, seed = seeded
        esc = seed('probe-4345-identity')

        result = await escalation_http_call(
            base_url,
            'stamp_triage',
            identity='agent:probe-4345',
            escalation_id=esc.id,
            triaged_by='spoofed',
        )

        assert 'error' not in result, f'Unexpected error: {result}'
        assert result['triaged_by'] == 'agent:probe-4345', (
            f'Expected the identity header to reach the server and win over the '
            f"spoofed tool arg, got: {result['triaged_by']!r}"
        )
        reread = queue.get(esc.id)
        assert reread is not None
        assert reread.triaged_by == 'agent:probe-4345'

    @pytest.mark.asyncio
    async def test_identity_none_omits_header_leaving_tool_arg_intact(
        self, seeded,
    ) -> None:
        """``identity=None`` sends NO header — never an empty one.

        Since S2 ε an empty identity header also counts as none
        (``escalation.models.parse_caller_identity``), so this test no longer
        tells an omitted identity header from an empty one: the tool arg
        survives either way. The omission stays observable end to end on the
        levels header, where an empty value is malformed
        (``bad_capability_header``). The assertions stay: an omitted identity
        header must leave *triaged_by* to the tool arg.
        """
        base_url, queue, seed = seeded
        esc = seed('probe-4345-omitted')

        result = await escalation_http_call(
            base_url,
            'stamp_triage',
            identity=None,
            escalation_id=esc.id,
            triaged_by='from-tool-arg',
        )

        assert 'error' not in result, f'Unexpected error: {result}'
        assert result['triaged_by'] == 'from-tool-arg', (
            f'Expected the tool arg to survive an OMITTED identity header; '
            f"got {result['triaged_by']!r} (=='' means the header was sent empty "
            f'rather than omitted)'
        )
        reread = queue.get(esc.id)
        assert reread is not None
        assert reread.triaged_by == 'from-tool-arg'

    @pytest.mark.asyncio
    async def test_verbatim_headers_reach_server_and_override_tool_arg(
        self, seeded,
    ) -> None:
        """A mapping passed as ``headers=`` is sent as-is and read server-side.

        This is the path the watcher's ``watcher_connection_headers()`` takes
        in ``test_capability_guard_http.py``.
        """
        base_url, queue, seed = seeded
        esc = seed('probe-9173-verbatim')

        result = await escalation_http_call(
            base_url,
            'stamp_triage',
            headers={IDENTITY_HEADER: 'agent:probe-9173'},
            escalation_id=esc.id,
            triaged_by='spoofed',
        )

        assert 'error' not in result, f'Unexpected error: {result}'
        assert result['triaged_by'] == 'agent:probe-9173'
        reread = queue.get(esc.id)
        assert reread is not None
        assert reread.triaged_by == 'agent:probe-9173'


# ---------------------------------------------------------------------------
# C6: no test module spells a capability header name
# ---------------------------------------------------------------------------


def _spells_capability_header(source: str) -> bool:
    """True iff *source* has a str ``ast.Constant`` equal to a title-case header name.

    The comparison is case-SENSITIVE: a lower-case spelling is not detected (see
    the comment on ``_CAPABILITY_HEADER_NAMES`` for where those live and why).

    The rule is deliberately BROAD: any bare-name Constant counts, wherever it
    appears -- an assignment, a dict key, a ``setdefault`` argument, an alias
    bound to a local, or a read subscript. Under C6 every one of those is a
    second copy of a name whose one home is ``escalation/src/escalation/models.py``.

    Prose needs no special case, and that is what makes an AST scan viable
    where a text grep is not. Comments never enter the AST; a docstring that
    DISCUSSES a header is a single Constant holding the whole paragraph, and a
    paragraph is not EQUAL to a bare header name.
    """
    return any(
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and node.value in _CAPABILITY_HEADER_NAMES
        for node in ast.walk(ast.parse(source))
    )


class TestHeaderNameDetector:
    """Pin the detector itself -- an unchecked guard is not a guard.

    ``_spells_capability_header`` is the whole mechanism behind the C6 scan,
    so its own true/false boundary is pinned here rather than left implied by
    the suite-wide scan below (which, on a healthy tree, passes whether or not
    the detector can see anything at all). The cells below spell the wire names
    inside SOURCE STRINGS, which are whole-snippet Constants and so do not trip
    the scan of this module.
    """

    @pytest.mark.parametrize(
        'source',
        [
            pytest.param(
                "headers['X-Escalation-Levels'] = levels",
                id='subscript-assign',
            ),
            pytest.param(
                "headers = {'X-Escalation-Identity': identity}",
                id='dict-literal',
            ),
            pytest.param(
                "_LEVELS = 'X-Escalation-Levels'\nheaders[_LEVELS] = levels",
                id='aliased-to-a-local',
            ),
            pytest.param(
                "headers.setdefault('X-Escalation-Levels', levels)",
                id='setdefault',
            ),
            pytest.param(
                "send(headers={'X-Escalation-Identity': who})",
                id='inline-kwarg-dict',
            ),
            pytest.param(
                "expected = headers['X-Escalation-Identity']",
                id='read-subscript',
            ),
        ],
    )
    def test_spellings_are_detected(self, source: str) -> None:
        """Every way of naming a header as a literal counts as a site.

        The aliased and ``setdefault`` cells are regression pins: both were
        invisible to an earlier shape-matching detector.
        """
        assert _spells_capability_header(source) is True

    @pytest.mark.parametrize(
        'source',
        [
            pytest.param(
                '"""Prose about the X-Escalation-Levels capability header."""',
                id='docstring-prose',
            ),
            pytest.param(
                '# X-Escalation-Levels mentioned in a comment\nx = 1',
                id='comment',
            ),
            pytest.param(
                "headers['X-Some-Other-Header'] = value",
                id='unrelated-header',
            ),
            pytest.param(
                'headers[LEVELS_HEADER] = levels',
                id='constant-reference',
            ),
        ],
    )
    def test_prose_and_constant_references_are_not_detected(
        self, source: str,
    ) -> None:
        """Discussing a header, or naming it through the constant, is fine."""
        assert _spells_capability_header(source) is False


def test_no_module_spells_a_title_case_capability_header_name() -> None:
    """C6: no module under ``escalation/tests/`` spells a title-case header name literally.

    Only the exact title-case wire spellings are scanned. The lower-case keys in
    the monkeypatched ``get_http_headers`` dicts of ``test_server.py`` and
    ``test_level_forbidden_audit.py`` are left to S2's repo-wide C6 scan.

    Every module reads ``LEVELS_HEADER`` / ``IDENTITY_HEADER`` from
    ``escalation.models``, the names' one home, which the server and every
    client also read. A literal copy reintroduced later would pass every other
    test on the day it was written; this is the assertion that catches it.
    """
    tests_dir = Path(__file__).parent
    sites: list[str] = []
    for path in sorted(tests_dir.rglob('*.py')):
        # rglob, not glob: ``escalation/tests/`` has subdirectories
        # (``fixtures/``), and a helper that migrated one level down is a
        # realistic place for a literal copy to land.
        if '__pycache__' in path.parts:
            continue
        relpath = path.relative_to(tests_dir).as_posix()
        if relpath in _EXEMPT_MODULES:
            continue
        if _spells_capability_header(path.read_text(encoding='utf-8')):
            sites.append(relpath)

    assert sites == [], (
        f'Expected no module under {tests_dir.name}/ to spell a title-case '
        f'capability header name ({sorted(_CAPABILITY_HEADER_NAMES)}) as a '
        f'literal, found: '
        f'{sites}.\n'
        'Import LEVELS_HEADER / IDENTITY_HEADER from escalation.models instead. '
        'The one independent pin of the wire values lives in '
        'test_caller_identity.py (the _EXEMPT_MODULES entry).'
    )
