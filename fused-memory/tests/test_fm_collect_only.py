"""collect_only answers only for a collection that finished.

Its callers assert that a node id is absent from the output. A collection that
never finished (an import error, a usage error) leaves every node id absent, so
returning its output would let those assertions pass on a crash.
"""

from __future__ import annotations

import pytest
from _fm_collect_only import FUSED_MEMORY_DIR, collect_only

pytestmark = pytest.mark.large


def test_a_collection_that_did_not_finish_fails_the_caller_with_its_output() -> None:
    missing_target = FUSED_MEMORY_DIR / 'tests' / 'test_no_such_module_for_collect_only.py'

    with pytest.raises(pytest.fail.Exception, match='file or directory not found'):
        collect_only(missing_target)
