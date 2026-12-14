"""What a merge verify hands the flake ledger's dispatcher-side recorder, as its suites
fake it.

A remote ``VerifyRunner``, the wire round trip a remote host's result takes back to the
dispatcher, and reify's chronic-flaky WARNING line that a verify's output can carry.
The suites that drive ``run_post_merge_verify`` share them from here, so reify's line
format, the contract ``chronic_flake.py`` parses, has one copy in those suites.

Imported by bare module name, like the other ``_``-prefixed helpers here.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import VerifyRunner, result_from_json, result_to_json

#: The name a fake remote runner reports, so the ``runner`` its ledger rows carry.
REMOTE = 'remote-lab-1'


def over_the_wire(result: VerifyResult) -> VerifyResult:
    """*result* as the dispatcher reads it back from a remote host, through the real
    runner codec.

    JSON hands ``verdict`` back as a plain ``str``, which is what makes the recorder's
    ``==``-not-``is`` verdict comparison load-bearing.
    """
    return result_from_json(result_to_json(result))


def remote_runner(*results: VerifyResult) -> MagicMock:
    """A remote ``VerifyRunner`` named :data:`REMOTE`, answering each dispatch with the
    next of *results*; ``run_merge_verify.await_args`` holds the spec it was last
    handed."""
    runner = MagicMock(spec=VerifyRunner)
    runner.name = REMOTE
    runner.is_local = False
    runner.run_merge_verify = AsyncMock(side_effect=list(results))
    return runner


def chronic_warning_line(
    member: str, *, count: int = 4, window: int = 20, threshold: int = 3,
) -> str:
    """reify ``tests/infra/run_all.sh::_ra_flaky_chronic_check``'s WARNING line for
    *member*, byte for byte: flaky in *count* of the last *window* recorded runs, at
    chronic threshold *threshold*."""
    return (
        f'WARNING: chronic flaky member {member} (flaky in {count} of last {window} '
        f'recorded runs; N={threshold}) -- run_all.sh serial retry-once is masking it; '
        f'observability only, not hard-failing (policy deferred, task #5142)'
    )
