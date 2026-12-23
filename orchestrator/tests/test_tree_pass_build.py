"""The one item billed the shared tree pass: it runs first in the pass's xdist group and builds the pass.

``conftest.py::pytest_collection_modifyitems`` puts this module first in
collection (``_tree_scan.py::builder_first``), and under ``--dist loadgroup``
xdist sends a group's items to its worker in collection order, so on the
group's worker nothing has built the pass when this test starts.  Its first
assertion re-proves that ordering on every run.  Sizing:
``shared/src/shared/testing_ceiling_anchors.py::WHOLE_TREE_SCAN_TEST_TIMEOUT``.
"""
from __future__ import annotations

import pytest
from _tree_pass_workers import tree_pass_already_built, tree_pass_for
from _tree_scan import TREE_PASS_XDIST_GROUP, analyses_requested_by
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]


def test_the_builder_builds_the_shared_tree_pass_before_any_consumer(request: pytest.FixtureRequest) -> None:
    assert not tree_pass_already_built(request.config), (
        'a shared-pass consumer ran before the builder on this worker and paid for the '
        'tree pass at the default ceiling: the builder must be first in collection '
        '(conftest.py::pytest_collection_modifyitems) and xdist must send the '
        f'{TREE_PASS_XDIST_GROUP!r} group in collection order'
    )

    tree_pass = tree_pass_for(request.config, request.session.items)

    for analysis in analyses_requested_by(request.session.items):
        assert tree_pass.facts(analysis), f'tree analysis {analysis.name!r} extracted no facts'
