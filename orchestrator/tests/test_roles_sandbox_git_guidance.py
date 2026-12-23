"""Guards for where ``agents/sandbox_git_guidance.py``'s guidance unit reaches.

What this module guards: ``SANDBOX_PICK_MARKER_GUIDANCE`` reaches exactly the
roles that run inside the OS sandbox and may edit files (derived from
``_role_splice_contract.is_sandboxed_writer``), once each, as its own section, and stays a sibling splice of the scope-boundary
block rather than part of it.

Every assertion is a containment, count or equality check against a NAMED live
constant: no regex over prose and no literal wording pin. The standing rule and
its rationale live in ``orchestrator/tests/_role_splice_contract.py``.
"""

from __future__ import annotations

from _role_splice_contract import (
    SpliceContract,
    assert_brace_free,
    assert_nonempty,
    assert_opens_own_section,
    is_sandboxed_writer,
)

from orchestrator.agents.roles import (
    ROLES,
    SCOPE_BOUNDARY_GUIDANCE,
    SCOPE_BOUNDARY_GUIDANCE_SIMPLE,
)
from orchestrator.agents.sandbox_git_guidance import SANDBOX_PICK_MARKER_GUIDANCE

#: The roles dispatched inside the OS sandbox that commit, so run the picks,
#: reverts and rebases whose markers a sandboxed git cannot delete.
_SANDBOXED_WRITER_ROLES = frozenset({'implementer', 'debugger', 'simple_task', 'leaf_owner'})

_CONTRACT = SpliceContract(
    constant_name='SANDBOX_PICK_MARKER_GUIDANCE',
    constant=SANDBOX_PICK_MARKER_GUIDANCE,
    roles=_SANDBOXED_WRITER_ROLES,
    role_set_name='_SANDBOXED_WRITER_ROLES',
    capability=is_sandboxed_writer,
    capability_description=(
        'is_sandboxed_writer (the role runs inside the OS sandbox, whose git '
        'cannot delete a ref, and may edit files)'
    ),
    all_roles=ROLES,
)


class TestSandboxPickMarkerSplice:
    """The pick-marker guidance reaches every sandboxed writer role, once."""

    def test_guidance_is_nonempty(self) -> None:
        assert_nonempty(
            'SANDBOX_PICK_MARKER_GUIDANCE',
            SANDBOX_PICK_MARKER_GUIDANCE,
            remedy='Restore the guidance unit in agents/sandbox_git_guidance.py.',
        )

    def test_guidance_is_brace_free(self) -> None:
        assert_brace_free(
            'SANDBOX_PICK_MARKER_GUIDANCE',
            SANDBOX_PICK_MARKER_GUIDANCE,
            remedy='Reword the guidance without a literal brace.',
        )

    def test_guidance_opens_its_own_section(self) -> None:
        assert_opens_own_section(
            'SANDBOX_PICK_MARKER_GUIDANCE',
            SANDBOX_PICK_MARKER_GUIDANCE,
            remedy=(
                'Spliced after the scope-boundary block, an unheaded paragraph '
                'reads as more scope-boundary text. Open it with "\\n## " and '
                'its own heading.'
            ),
        )

    def test_role_set_matches_the_sandboxed_writer_capability(self) -> None:
        _CONTRACT.assert_role_set_matches_capability(
            remedy=(
                'A role newly sandboxed that may edit files meets the same '
                'undeletable pick markers: add it to _SANDBOXED_WRITER_ROLES and '
                'splice SANDBOX_PICK_MARKER_GUIDANCE into its prompt. A role no '
                'longer a sandboxed writer: remove it from the set and drop its '
                'splice.'
            ),
        )

    def test_every_sandboxed_writer_role_carries_the_guidance(self) -> None:
        _CONTRACT.assert_every_role_carries(
            remedy=(
                'Splice SANDBOX_PICK_MARKER_GUIDANCE into the role in roles.py, '
                'immediately after its SCOPE_BOUNDARY_GUIDANCE or '
                'SCOPE_BOUNDARY_GUIDANCE_SIMPLE term.'
            ),
        )

    def test_no_other_role_carries_the_guidance(self) -> None:
        _CONTRACT.assert_no_other_role_carries(
            remedy=(
                'Remove the splice: an unsandboxed role\'s git can delete a ref, '
                'and a read-only role runs no pick, revert or rebase, so the '
                'guidance is dead weight there.'
            ),
        )

    def test_the_guidance_is_spliced_exactly_once(self) -> None:
        # absent_ok=True leaves a missing splice to fail only the containment
        # test above: one root cause, one failing test.
        _CONTRACT.assert_spliced_exactly_once(
            absent_ok=True,
            remedy='Keep exactly one SANDBOX_PICK_MARKER_GUIDANCE term per sandboxed writer role.',
        )

    def test_the_scope_boundary_units_do_not_contain_it(self) -> None:
        remedy = (
            'Keep SANDBOX_PICK_MARKER_GUIDANCE a sibling splice after the '
            'scope-boundary term; do not fold it into _SCOPE_BOUNDARY_FACTS, '
            'where it would separate the scope facts from the recourse that '
            'answers them.'
        )
        assert SANDBOX_PICK_MARKER_GUIDANCE not in SCOPE_BOUNDARY_GUIDANCE, (
            f'SCOPE_BOUNDARY_GUIDANCE contains SANDBOX_PICK_MARKER_GUIDANCE. {remedy}'
        )
        assert SANDBOX_PICK_MARKER_GUIDANCE not in SCOPE_BOUNDARY_GUIDANCE_SIMPLE, (
            f'SCOPE_BOUNDARY_GUIDANCE_SIMPLE contains SANDBOX_PICK_MARKER_GUIDANCE. {remedy}'
        )
