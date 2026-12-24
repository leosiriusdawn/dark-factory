"""Tests for ``shared.prd_attribution_core``: the pure PRD lineage resolver
(PRD dashboard-tasks-pin-queue-overhaul §4 shared kernels; rules from
dashboard-prd-lanes §4.1–§4.3)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

from shared.prd_attribution_core import (
    LINEAGE_FACT_KEYS,
    MAX_HOPS,
    Attribution,
    LineageFacts,
    LinkField,
    LocalLink,
    PrdKey,
    UnresolvableLink,
    Unresolved,
    UnresolvedReason,
    attribute,
    coalesce_prd,
    lineage_facts,
    normalise_prd_key,
    parse_link,
)
from shared.testing_own_time import run_on_own_time

# The layering probe spawns one interpreter (docs/test-cost-classes.md).
pytestmark = pytest.mark.medium

#: A fresh-interpreter import of a stdlib-only leaf costs well under a second
#: of CPU; bounded by the child's own time, as in test_usage_gate_layering.py.
_PROBE_OWN_TIME_BUDGET_SECS = 60.0

ROOT = '/home/leo/src/dark-factory'

#: This worktree's src tree, which the layering probe's child must import.
_SRC = Path(__file__).resolve().parent.parent / 'src'


# ---------------------------------------------------------------------------
# The PRD a task names itself
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('metadata', 'expected'),
    [
        ({'prd_path': 'plans/a-prd.md#notes'}, 'plans/a-prd.md'),
        ({'prd_path': 'plans/a-prd.md§Contract'}, 'plans/a-prd.md'),
        ({'prd_path': '  plans/a-prd.md  '}, 'plans/a-prd.md'),
        ({'prd': 'docs/legacy-prd.md'}, 'docs/legacy-prd.md'),
        ({'prd_ref': 'docs/ref-prd.md'}, 'docs/ref-prd.md'),
        ({'prd_path': 'plans/win.md', 'prd': 'plans/lose.md', 'prd_ref': 'x.md'}, 'plans/win.md'),
        ({'prd_path': '#only-anchor', 'prd': 'plans/fallback.md'}, 'plans/fallback.md'),
        ({'prd_path': 123}, None),
        ({}, None),
    ],
    ids=[
        'anchor', 'section', 'whitespace', 'legacy_prd', 'legacy_prd_ref', 'precedence',
        'suffix_only_falls_through', 'non_string', 'absent',
    ],
)
def test_coalesce_prd(metadata, expected):
    assert coalesce_prd(metadata) == expected


@pytest.mark.parametrize(
    ('raw', 'expected'),
    [
        ('plans/x-prd.md', PrdKey('plans/x-prd.md')),
        ('./plans/x-prd.md', PrdKey('plans/x-prd.md')),
        (f'{ROOT}/plans/x-prd.md', PrdKey('plans/x-prd.md')),
        ('/elsewhere/plans/x-prd.md', Unresolved(UnresolvedReason.FOREIGN_PRD)),
        ('../reify/plans/y-prd.md', Unresolved(UnresolvedReason.FOREIGN_PRD)),
    ],
    ids=['relative', 'dot_relative', 'absolute_under_root', 'absolute_elsewhere', 'escape'],
)
def test_normalise_prd_key(raw, expected):
    assert normalise_prd_key(raw, ROOT) == expected


# ---------------------------------------------------------------------------
# The task's lineage link
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('value', [12, ' 12 '], ids=['int', 'padded_digits'])
def test_parse_link_local(value):
    assert parse_link({'spawned_from': value}) == LocalLink(LinkField.SPAWNED_FROM, 12)


def test_parse_link_cross_project():
    assert parse_link({'cross_repo_refile_of': ' reify:5569 '}) == UnresolvableLink(
        LinkField.CROSS_REPO_REFILE_OF, UnresolvedReason.CROSS_PROJECT_LINK, 'reify:5569',
    )


@pytest.mark.parametrize(
    'value', [{'id': 12}, 'cand-12', True, 0, -3],
    ids=['dict', 'candidate_string', 'bool', 'zero', 'negative'],
)
def test_parse_link_unparseable(value):
    link = parse_link({'x_recovered_from_task': value})
    assert isinstance(link, UnresolvableLink)
    assert (link.field, link.reason) == (
        LinkField.X_RECOVERED_FROM_TASK, UnresolvedReason.UNPARSEABLE_LINK,
    )


def test_parse_link_takes_the_first_present_field_and_skips_none():
    assert parse_link({'cross_repo_refile_of': 40, 'spawned_from': 7}) == LocalLink(
        LinkField.SPAWNED_FROM, 7,
    )
    assert parse_link({'spawned_from': None, 'cross_repo_refile_of': 40}) == LocalLink(
        LinkField.CROSS_REPO_REFILE_OF, 40,
    )
    assert parse_link({'prd_path': 'plans/x-prd.md'}) is None


def test_unresolvable_link_refuses_a_reason_it_cannot_carry():
    with pytest.raises(ValueError, match='missing_target'):
        UnresolvableLink(LinkField.SPAWNED_FROM, UnresolvedReason.MISSING_TARGET, '12')


# ---------------------------------------------------------------------------
# lineage_facts: the one parse of a task's metadata for the resolver
# ---------------------------------------------------------------------------


def test_lineage_facts_of_bare_metadata():
    assert lineage_facts({}, ROOT) == LineageFacts(own_prd=None, link=None, multi_link=False)


def test_lineage_facts_normalises_the_own_prd_and_parses_the_link():
    facts = lineage_facts(
        {'prd_path': f'{ROOT}/plans/x-prd.md#notes', 'spawned_from': '12'}, ROOT,
    )
    assert facts == LineageFacts(
        own_prd=PrdKey('plans/x-prd.md'),
        link=LocalLink(LinkField.SPAWNED_FROM, 12),
        multi_link=False,
    )


def test_lineage_facts_flags_two_link_keys_and_follows_precedence():
    facts = lineage_facts({'spawned_from': 12, 'cross_repo_refile_of': 'reify:5'}, ROOT)
    assert facts.multi_link is True
    assert facts.link == LocalLink(LinkField.SPAWNED_FROM, 12)


def test_lineage_fact_keys_are_every_key_the_resolver_reads():
    assert LINEAGE_FACT_KEYS == (
        'prd_path', 'prd', 'prd_ref',
        'spawned_from', 'x_recovered_from_task', 'cross_repo_refile_of',
    )


def test_lineage_facts_reads_nothing_beyond_its_keys():
    metadata = {
        'prd': 'plans/x-prd.md', 'cross_repo_refile_of': 4, 'spawned_from': None,
        'done_provenance': {'kind': 'merged'}, 'files': ['a.py'],
    }
    projected = {key: metadata[key] for key in LINEAGE_FACT_KEYS if key in metadata}
    assert lineage_facts(projected, ROOT) == lineage_facts(metadata, ROOT)


# ---------------------------------------------------------------------------
# attribute: every task's PRD, by its own provenance or its lineage chain
# ---------------------------------------------------------------------------


def _facts(metadata_by_id: dict[int, dict]) -> dict[int, LineageFacts]:
    return {task_id: lineage_facts(metadata, ROOT) for task_id, metadata in metadata_by_id.items()}


def _chain(head: int, length: int, prd: str) -> dict[int, dict]:
    """``length`` links from *head* down to a root carrying *prd*: ids head..head-length."""
    root = head - length
    chain: dict[int, dict] = {root: {'prd_path': prd}}
    for task_id in range(root + 1, head + 1):
        chain[task_id] = {'spawned_from': task_id - 1}
    return chain


_TREE: dict[int, dict] = {
    1: {'prd_path': 'plans/a-prd.md'},
    **_chain(106, 6, 'plans/six-prd.md'),
    20: {'spawned_from': 21},
    21: {'spawned_from': 20},
    22: {'spawned_from': 20},
    **_chain(909, 9, 'plans/deep-prd.md'),
    30: {'spawned_from': 'reify:5569'},
    31: {'spawned_from': {'id': 3}},
    33: {'spawned_from': 99999},
    34: {},
    35: {'spawned_from': 36},
    36: {},
    37: {'prd': '/elsewhere/plans/x-prd.md', 'spawned_from': 1},
    38: {'spawned_from': 37},
    39: {'spawned_from': 1, 'cross_repo_refile_of': 'reify:4'},
}


def _attributed() -> dict[int, Attribution]:
    return dict(attribute(_facts(_TREE))[0])


def test_every_task_is_attributed():
    assert set(_attributed()) == set(_TREE)


def test_direct_task_is_attributed_at_hop_zero():
    result = _attributed()[1]
    assert result == Attribution(prd='plans/a-prd.md', hops=0, unresolved=None)
    assert result.direct is True


@pytest.mark.parametrize('hops', range(1, 7))
def test_chain_resolves_to_its_root_prd(hops):
    result = _attributed()[100 + hops]
    assert result == Attribution(prd='plans/six-prd.md', hops=hops, unresolved=None)
    assert result.direct is False


def test_two_cycle_and_a_task_leading_into_it():
    attributions = _attributed()
    assert attributions[20] == Attribution(prd=None, hops=1, unresolved=UnresolvedReason.CYCLE)
    assert attributions[21] == Attribution(prd=None, hops=1, unresolved=UnresolvedReason.CYCLE)
    assert attributions[22] == Attribution(prd=None, hops=2, unresolved=UnresolvedReason.CYCLE)


def test_nine_hop_chain_exceeds_depth_while_eight_hops_resolve():
    attributions = _attributed()
    assert attributions[909] == Attribution(
        prd=None, hops=MAX_HOPS, unresolved=UnresolvedReason.DEPTH_EXCEEDED,
    )
    assert attributions[908] == Attribution(prd='plans/deep-prd.md', hops=MAX_HOPS, unresolved=None)


@pytest.mark.parametrize(
    ('task_id', 'expected'),
    [
        (30, Attribution(prd=None, hops=0, unresolved=UnresolvedReason.CROSS_PROJECT_LINK)),
        (31, Attribution(prd=None, hops=0, unresolved=UnresolvedReason.UNPARSEABLE_LINK)),
        (33, Attribution(prd=None, hops=0, unresolved=UnresolvedReason.MISSING_TARGET)),
        (34, Attribution(prd=None, hops=0, unresolved=UnresolvedReason.NO_LINK)),
        (35, Attribution(prd=None, hops=1, unresolved=UnresolvedReason.ROOT_WITHOUT_PRD)),
        (37, Attribution(prd=None, hops=0, unresolved=UnresolvedReason.FOREIGN_PRD)),
        (38, Attribution(prd=None, hops=1, unresolved=UnresolvedReason.FOREIGN_PRD)),
        (39, Attribution(prd='plans/a-prd.md', hops=1, unresolved=None)),
    ],
    ids=[
        'cross_project', 'unparseable', 'missing_target', 'no_link', 'root_without_prd',
        'own_foreign_prd', 'foreign_ancestor', 'multi_link_follows_precedence',
    ],
)
def test_unresolved_and_edge_cases(task_id, expected):
    assert _attributed()[task_id] == expected


def test_the_multi_link_count_is_one_per_task_carrying_two_links():
    assert attribute(_facts(_TREE))[1] == 1


def test_attribution_is_independent_of_iteration_order():
    ascending = dict(attribute(_facts(dict(sorted(_TREE.items()))))[0])
    descending = dict(attribute(_facts(dict(sorted(_TREE.items(), reverse=True))))[0])
    assert ascending == descending


@pytest.mark.parametrize('descending', [False, True], ids=['ascending', 'descending'])
def test_a_missing_target_at_the_depth_limit_exceeds_depth(descending):
    ids = sorted(range(1, 10), reverse=descending)
    metadata = {task_id: {'spawned_from': task_id + 1} for task_id in ids}
    metadata[9] = {'spawned_from': 99999}
    attributions = attribute(_facts({task_id: metadata[task_id] for task_id in ids}))[0]
    assert attributions[1] == Attribution(
        prd=None, hops=MAX_HOPS, unresolved=UnresolvedReason.DEPTH_EXCEEDED,
    )
    assert attributions[2] == Attribution(prd=None, hops=7, unresolved=UnresolvedReason.MISSING_TARGET)


@pytest.mark.parametrize(
    ('kwargs', 'named'),
    [
        ({'prd': 'k', 'hops': 0, 'unresolved': UnresolvedReason.CYCLE}, 'cycle'),
        ({'prd': None, 'hops': 0, 'unresolved': None}, 'prd'),
        ({'prd': 'k', 'hops': MAX_HOPS + 1, 'unresolved': None}, str(MAX_HOPS + 1)),
    ],
    ids=['prd_and_reason', 'neither', 'hops_over_max'],
)
def test_attribution_refuses_an_impossible_value(kwargs, named):
    with pytest.raises(ValueError, match=named):
        Attribution(**kwargs)


# ---------------------------------------------------------------------------
# Layering: the shared kernel stands below every consumer
# ---------------------------------------------------------------------------


def test_importing_the_core_loads_nothing_but_the_stdlib():
    probe = (
        'import json, sys; before = set(sys.modules); '
        'import shared.prd_attribution_core as core; '
        'print(json.dumps({"file": core.__file__, "loaded": sorted('
        'm for m in set(sys.modules) - before '
        "if m.split('.')[0] not in sys.stdlib_module_names)}))"
    )
    env = {**os.environ, 'PYTHONPATH': f'{_SRC}{os.pathsep}' + os.environ.get('PYTHONPATH', '')}
    result = run_on_own_time(
        [sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS, env=env,
    )
    assert result.returncode == 0, result.stderr
    measured = json.loads(result.stdout)
    assert Path(measured['file']).resolve() == _SRC / 'shared' / 'prd_attribution_core.py'
    assert measured['loaded'] == ['shared', 'shared.prd_attribution_core']
