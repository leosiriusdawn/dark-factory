"""Tests for dashboard.data.outcome_colors: outcome families keyed by the imported OutcomeKind members.

The family table is keyed by shared/src/shared/merge_outcomes.py::OutcomeKind
itself, so a member added there is untabled until it is given a family, and
the totality test names it. A recorded string that names no member is a
retired code, rendered from the retired ramp (boundary row 8).
"""

from __future__ import annotations

from types import MappingProxyType

import pytest
from shared.merge_outcomes import OutcomeKind

from dashboard.data.outcome_colors import (
    OUTCOME_FAMILY,
    RETIRED_FAMILY,
    OutcomeFamily,
    assign_outcome_colors,
    family_of,
    served_family,
    untabled_members,
)

# The frontend defensive fallback from charts.jsx PALETTE.accent.
_CP_ACCENT = 'oklch(0.72 0.14 230)'

_RETIRED = ('superseded', 'blocked')


def _members_of(family: OutcomeFamily) -> list[OutcomeKind]:
    return [member for member in OutcomeKind if OUTCOME_FAMILY[member] is family]


# --- (a) totality ---------------------------------------------------------------


def test_every_outcome_kind_member_has_a_family():
    untabled = untabled_members(OUTCOME_FAMILY)

    assert untabled == [], f'OutcomeKind members with no OUTCOME_FAMILY entry: {untabled}'


@pytest.mark.parametrize('missing', list(OutcomeKind))
def test_untabled_members_names_exactly_the_member_a_table_lacks(missing):
    seeded = {member: family for member, family in OUTCOME_FAMILY.items() if member is not missing}

    assert untabled_members(seeded) == [missing]


def test_untabled_members_are_in_enum_order():
    members = list(OutcomeKind)
    seeded = {member: OUTCOME_FAMILY[member] for member in members[1:-1]}

    assert untabled_members(seeded) == [members[0], members[-1]]


def test_the_family_table_is_a_read_only_proxy():
    assert isinstance(OUTCOME_FAMILY, MappingProxyType)


# --- (b) family_of --------------------------------------------------------------


def test_main_health_red_is_a_terminal_failure():
    assert family_of(OutcomeKind.main_health_red) is OutcomeFamily.terminal_failure


@pytest.mark.parametrize('member', list(OutcomeKind))
def test_family_of_a_member_is_its_table_entry(member):
    assert family_of(member) is OUTCOME_FAMILY[member]
    assert family_of(member.value) is OUTCOME_FAMILY[member]


@pytest.mark.parametrize('recorded', _RETIRED)
def test_family_of_a_retired_code_is_none(recorded):
    assert family_of(recorded) is None


# --- served_family: the family the outcome chart serves ---------------------------


@pytest.mark.parametrize('member', list(OutcomeKind))
def test_a_member_is_served_its_family_value(member):
    assert served_family(member.value) == OUTCOME_FAMILY[member].value


@pytest.mark.parametrize('recorded', _RETIRED)
def test_a_retired_code_is_served_the_retired_family(recorded):
    assert served_family(recorded) == RETIRED_FAMILY


def test_the_retired_family_is_no_outcome_family():
    assert RETIRED_FAMILY not in {family.value for family in OutcomeFamily}


# --- (c) assign_outcome_colors -----------------------------------------------------


@pytest.mark.parametrize('family', list(OutcomeFamily))
def test_every_member_of_one_family_gets_a_distinct_shade(family):
    members = _members_of(family)

    colors = assign_outcome_colors([member.value for member in members])

    assert members, f'family {family} has no member'
    assert len(set(colors)) == len(members), (family, members, colors)


def _family_bases() -> dict[OutcomeFamily, str]:
    return {
        family: assign_outcome_colors([_members_of(family)[0].value])[0]
        for family in OutcomeFamily
    }


def test_a_retired_code_takes_a_shade_off_every_family_base_and_the_accent():
    (color,) = assign_outcome_colors(['superseded'])

    assert color != _CP_ACCENT
    assert color not in _family_bases().values()


def test_two_distinct_retired_codes_get_distinct_shades():
    done, superseded, blocked = assign_outcome_colors(['done', *_RETIRED])

    assert superseded != blocked
    assert done not in (superseded, blocked)


def test_every_member_and_a_retired_code_in_chart_order_have_no_adjacent_collision():
    """MergeAttempts.outcome_chart orders equal counts alphabetically."""
    labels = sorted([*(member.value for member in OutcomeKind), 'superseded'])

    colors = assign_outcome_colors(labels)

    assert len(colors) == len(labels)
    for i in range(len(colors) - 1):
        assert colors[i] != colors[i + 1], (
            f'adjacent colour collision at {labels[i]!r} and {labels[i + 1]!r}: {colors[i]!r}'
        )


def test_assign_outcome_colors_is_deterministic():
    labels = ['done', 'superseded', 'cas_retry', 'conflict']

    assert assign_outcome_colors(labels) == assign_outcome_colors(labels)


def test_empty_input_returns_empty_list():
    assert assign_outcome_colors([]) == []
