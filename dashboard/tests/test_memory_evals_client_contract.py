"""The memory-eval client's vocabulary against the producer's: the half jsdom cannot see.

The browser renders what ``memory_evals_fmt.js`` and ``data.js`` declare, and
the server emits what ``dashboard/data/memory_evals.py`` and
``dashboard/data/redux_api.py`` declare. Neither node nor a jsdom window can
import a Python frozenset, so this module runs
``dashboard/tests/js/_memory_evals_client_probe.mjs``, which loads every
classic script index.html loads and prints the client's public globals as
JSON, and compares them with the producer itself:

* the pre-fetch ``DF_DATA.MEMORY_EVALS`` seed is the server's own default body;
* ``VERDICT_BASES`` covers exactly ``_KNOWN_VERDICTS``, and
  ``PARITY_REFINEMENT`` and ``PARITY_PLAIN`` split exactly ``PARITY_STATES``;
* every producer verdict and parity earns a badge that neither reads as
  unreadable nor marks an unrecognised parity; every ``_open`` state discloses
  its live escalation, and every ``unknown_verdict`` state reads as broken.

The within-JS half (labels compose onto the verdict base, absent and
unreadable read differently) is ``dashboard/tests/js/memory_evals_fmt.test.mjs``'s.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _dashboard_helpers import node_path
from shared.testing_own_time import run_on_own_time

from dashboard.data.memory_evals import _KNOWN_VERDICTS, PARITY_STATES
from dashboard.data.redux_api import shape_memory_evals

pytestmark = pytest.mark.large

_PROBE = Path(__file__).parent / 'js' / '_memory_evals_client_probe.mjs'

# Node's own time to load the classic scripts and print the globals; a loaded
# host stretches only the wall clock, which run_on_own_time does not count.
_PROBE_OWN_TIME_BUDGET_S = 120.0

_VERDICTS = 'memory_evals.py::_KNOWN_VERDICTS'
_PARITIES = 'memory_evals.py::PARITY_STATES'


@pytest.fixture(scope='module')
def probe() -> dict[str, Any]:
    """The client's memory-eval globals, read by the probe for the producer's vocabulary."""
    vocabulary = {'verdicts': sorted(_KNOWN_VERDICTS), 'parities': sorted(PARITY_STATES)}
    result = run_on_own_time(
        [node_path(), str(_PROBE), json.dumps(vocabulary)],
        budget=_PROBE_OWN_TIME_BUDGET_S,
    )
    assert result.returncode == 0, (
        f'{_PROBE.name} exited {result.returncode}\n'
        f'stdout: {result.stdout}\nstderr: {result.stderr}'
    )
    return json.loads(result.stdout)


def test_the_pre_fetch_seed_is_the_servers_default_body(probe: dict[str, Any]) -> None:
    default = shape_memory_evals()['MEMORY_EVALS']
    assert probe['seed'] == default, (
        "data.js's DF_DATA.MEMORY_EVALS seed differs from "
        'redux_api.py::shape_memory_evals() with no arguments, the body the '
        'route serves over no artifacts. The pre-fetch render and a real empty '
        'response must be indistinguishable, so the section never has to branch '
        f'on which it got.\nseed:    {probe["seed"]}\ndefault: {default}'
    )


def test_every_producer_verdict_has_a_badge_base_and_no_base_is_dead(probe: dict[str, Any]) -> None:
    declared = set(probe['verdict_table'])

    unhandled = _KNOWN_VERDICTS - declared
    assert unhandled == set(), (
        f'{_VERDICTS} member(s) {sorted(unhandled)} have no VERDICT_BASES entry '
        'in memory_evals_fmt.js. The server persists these today, so each falls '
        "to the present-but-unreadable branch and renders 'unreadable verdict' "
        'as a `badge bad`: a judged metric displayed as broken tooling.'
    )
    dead = declared - _KNOWN_VERDICTS
    assert dead == set(), (
        f'VERDICT_BASES in memory_evals_fmt.js declares {sorted(dead)}, which '
        f'are not in {_VERDICTS}: memory_evals.py::_verdict_class buckets '
        'anything outside that frozenset to `unknown_verdict` before it reaches '
        'the table, so these are dead branches no payload can reach.'
    )


def test_the_parity_tables_split_exactly_the_producer_states(probe: dict[str, Any]) -> None:
    refined = set(probe['refined'])
    plain = set(probe['plain'])

    overlap = refined & plain
    assert overlap == set(), (
        f'{sorted(overlap)} appear in both PARITY_REFINEMENT and PARITY_PLAIN in '
        'memory_evals_fmt.js. A state is either refined or deliberately plain; '
        'declaring both makes the plain list stop meaning "considered and declined".'
    )
    unhandled = PARITY_STATES - (refined | plain)
    assert unhandled == set(), (
        f'{_PARITIES} member(s) {sorted(unhandled)} appear in neither '
        'PARITY_REFINEMENT nor PARITY_PLAIN in memory_evals_fmt.js. The server '
        'can emit these today, and the badge marks each as an unrecognised parity.'
    )
    dead = (refined | plain) - PARITY_STATES
    assert dead == set(), (
        f'{sorted(dead)} are declared in memory_evals_fmt.js but are not in '
        f'{_PARITIES}: the producer cannot emit them, so they are dead branches.'
    )


def test_no_producer_verdict_reads_as_unreadable_or_absent(probe: dict[str, Any]) -> None:
    for verdict, badge in sorted(probe['verdict_badges'].items()):
        assert badge['label'] not in ('unreadable verdict', 'no verdict'), (
            f'verdictBadge in memory_evals_fmt.js renders the {_VERDICTS} member '
            f'{verdict!r} as {badge["label"]!r}: a verdict the server persists '
            'reads as broken tooling or as unmeasured. Give it a VERDICT_BASES entry.'
        )


def test_no_producer_parity_is_marked_unrecognised(probe: dict[str, Any]) -> None:
    for parity, badge in sorted(probe['parity_badges'].items()):
        assert 'unrecognised parity' not in badge['label'], (
            f'verdictBadge in memory_evals_fmt.js marks the {_PARITIES} member '
            f'{parity!r} as an unrecognised parity ({badge["label"]!r}). Add it to '
            'PARITY_REFINEMENT, or to PARITY_PLAIN if the verdict badge already '
            'says everything there is to say.'
        )


def test_every_open_parity_state_discloses_its_live_escalation(probe: dict[str, Any]) -> None:
    open_states = {state for state in PARITY_STATES if state.endswith('_open')}
    assert open_states, (
        f'no {_PARITIES} member ends in `_open`: the naming convention this test '
        'derives its states from is gone, so it would pass vacuously.'
    )
    for state in sorted(open_states):
        badge = probe['parity_badges'][state]
        assert badge['label'].endswith(' · escalation open'), (
            f'verdictBadge in memory_evals_fmt.js renders {state!r} as '
            f'{badge["label"]!r}: an escalation is open on that row, and the '
            "badge must say so in the same words every `_open` state uses. A "
            'state in PARITY_PLAIN renders as the bare verdict badge, identical '
            'to the same verdict with nothing filed.'
        )
        assert badge['cls'] != 'badge ok', (
            f'verdictBadge in memory_evals_fmt.js renders {state!r} as '
            "'badge ok'. An escalation is open on that row, so its badge may "
            'follow the verdict down to warn, never to healthy.'
        )


def test_every_unknown_verdict_state_reads_as_broken(probe: dict[str, Any]) -> None:
    unknown = {state for state in PARITY_STATES if state.startswith('unknown_verdict')}
    assert unknown, (
        f'no {_PARITIES} member starts with `unknown_verdict`: this test would '
        'pass vacuously. Re-derive it from whatever the producer renamed the '
        'out-of-vocabulary state to.'
    )
    for state in sorted(unknown):
        badge = probe['parity_badges'][state]
        assert badge['cls'] not in ('badge ok', 'badge muted'), (
            f'verdictBadge in memory_evals_fmt.js renders {state!r} as '
            f'{badge["cls"]!r}. The verdict is present and outside the '
            'vocabulary, so the row is broken: it may borrow neither the healthy '
            'badge nor the neutral not-measured one (PARITY_REFINEMENT).'
        )
