"""``return_contract.py``'s copy of the PRD-family path rule agrees with its home, ``shared.capability_manifest``.

The review-all program imports no third-party package
(``plans/review-all-program-tooling-prd.md``, Import rule; every script runs
under ``-I -S``), and ``shared.capability_manifest`` imports pydantic and yaml,
so ``return_contract`` keeps a stdlib copy of the suffixes and the stem rule.
This suite pins that copy to the home until ticket
``tkt_0RYEBCN3QA7TBHAK9NMQBG6ETN`` moves the rule somewhere both can import.
"""
from __future__ import annotations

import pytest
from review_all_program_cli import RUN_ID, load_program_module

from shared import capability_manifest

pytestmark = pytest.mark.medium

return_contract = load_program_module('return_contract')
state = load_program_module('state')

_PRD_PATHS = [
    'plans/x-prd.md', 'docs/prds/review-all-s1.md', 'plans/x.prd.md', 'plans/x-prd', 'docs/prds/v1.2', 'plans/x-prd.md\n',
]


def test_the_suffixes_are_the_homes():
    assert return_contract.SIDECAR_SUFFIX == capability_manifest.SIDECAR_SUFFIX
    assert return_contract.MANIFEST_SUFFIX == capability_manifest.MD_TWIN_SUFFIX


@pytest.mark.parametrize('prd_path', _PRD_PATHS)
def test_family_path_is_the_homes_rule(prd_path):
    assert return_contract.family_path(prd_path, return_contract.SIDECAR_SUFFIX) == capability_manifest.sidecar_path(
        prd_path
    )
    assert return_contract.family_path(prd_path, return_contract.MANIFEST_SUFFIX) == capability_manifest.md_twin_path(
        prd_path
    )


@pytest.mark.parametrize('prd_path', _PRD_PATHS)
def test_an_author_example_names_the_homes_family_paths(prd_path):
    identity = return_contract.ExampleIdentity(
        run_id=RUN_ID, stream='S1', pass_=state.Pass.AUTHOR, item=None,
        session=state.Session(kind=state.SessionKind.AGENT, title='S1 author'), prd_path=prd_path,
        keys=('fk-0000000000a1',), other_stream='S2',
    )
    example = return_contract.example(identity)
    assert example['sidecar_path'] == capability_manifest.sidecar_path(prd_path)
    assert example['manifest_path'] == capability_manifest.md_twin_path(prd_path)
