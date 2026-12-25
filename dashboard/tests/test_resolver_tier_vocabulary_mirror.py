"""The frontend's resolver-tier handling mirrors escalation.classify.RESOLVER_TIERS.

INV-10 tier 2 (docs/legibility/design-invariants.md): the live Python tuple is
compared with what the frontend DOES with the tiers, read through
dashboard/tests/js/_resolver_tier_probe.mjs, which renders the real scripts
in the jsdom harness. A tier missing from the analytics tab's whitelist would
fold into 'other-auto' (tab_escalation_analytics.jsx::resolverTierKey) and
render as the wrong signal; a tier the flow layout does not know is placed out
of canonical order (esc_flow_layout.js::TIER_ORDER).

Not caught: a stale EXTRA entry in esc_flow_layout.js's TIER_ORDER (it has no
rendered effect), and a stale colour key for 'unknown' itself.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _dashboard_helpers import node_path
from escalation.classify import RESOLVER_TIERS
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.large

_PROBE = Path(__file__).parent / 'js' / '_resolver_tier_probe.mjs'

# Node's own time to build the jsdom window and render the probe; a loaded host
# stretches only the wall clock, which run_on_own_time does not count.
_PROBE_OWN_TIME_BUDGET_S = 120.0


@pytest.fixture(scope='module')
def frontend() -> dict:
    """The probe's report for the live tiers: ``{flow: [...], stacks: [{key, color}, ...]}``."""
    result = run_on_own_time(
        [node_path(), str(_PROBE), json.dumps(list(RESOLVER_TIERS))],
        budget=_PROBE_OWN_TIME_BUDGET_S,
    )
    assert result.returncode == 0, (
        f'{_PROBE.name} exited {result.returncode}\n'
        f'stdout: {result.stdout}\nstderr: {result.stderr}'
    )
    return json.loads(result.stdout)


def test_the_flow_layout_orders_the_record_tiers_canonically(frontend: dict):
    """Handed the tiers in reverse, the flow diagram's tier column lists them as RESOLVER_TIERS does."""
    assert frontend['flow'] == list(RESOLVER_TIERS)


def test_the_tier_absorption_chart_stacks_exactly_the_record_vocabulary(frontend: dict):
    """No record tier folds into 'other-auto', and the chart stacks no tier the records lack."""
    assert [stack['key'] for stack in frontend['stacks']] == list(RESOLVER_TIERS)


def test_every_record_tier_draws_in_a_colour_of_its_own(frontend: dict):
    """A tier whose colour entry no longer names it falls back to the neutral colour 'unknown' uses."""
    colours = [stack['color'] for stack in frontend['stacks']]
    assert len(set(colours)) == len(RESOLVER_TIERS), colours
