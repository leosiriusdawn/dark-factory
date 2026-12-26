"""Tests for verify's shared node-id helpers.

``verify._extract_failing_test_ids`` recovers pytest node-ids from raw test
output, and ``verify._group_node_ids_by_subproject`` maps them onto their
owning subprojects. The main probe and the merge-gate flake engine both use
them to re-run named failures in isolation.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from orchestrator.config import ModuleConfig

# ---------------------------------------------------------------------------
# task-2370 step-1: _extract_failing_test_ids — pure node-id extraction
# ---------------------------------------------------------------------------


class TestExtractFailingTestIds:
    """task-2370 step-1: verify._extract_failing_test_ids(test_output) -> list[str].

    Pure helper (no I/O) that recovers pytest node-ids from raw test output.
    Its live callers are the main probe and the merge-gate flake engine
    (verify.py::confirm_isolated_rerun_verdict), which re-run the named
    failures in isolation.
    """

    def test_extracts_node_ids_from_failed_lines(self) -> None:
        """FAILED lines yield node-ids, including a parametrized case and a
        line with a trailing ' - AssertionError: ...' reason."""
        from orchestrator import verify as verify_module

        output = (
            'FAILED orchestrator/tests/test_x.py::test_y\n'
            "FAILED orchestrator/tests/test_x.py::test_z[case-1] - AssertionError: boom\n"
        )
        assert verify_module._extract_failing_test_ids(output) == [
            'orchestrator/tests/test_x.py::test_y',
            'orchestrator/tests/test_x.py::test_z[case-1]',
        ]

    def test_extracts_node_id_from_error_line(self) -> None:
        """A fixture/teardown ``ERROR <nodeid>`` short-summary line yields the
        node-id, same as a FAILED line (robustness-masking fix, task 2370
        amendment)."""
        from orchestrator import verify as verify_module

        output = 'ERROR orchestrator/tests/test_x.py::test_y - Exception: setup boom\n'
        assert verify_module._extract_failing_test_ids(output) == [
            'orchestrator/tests/test_x.py::test_y',
        ]

    def test_extracts_file_from_bare_error_collection_line(self) -> None:
        """A collection-level ``ERROR <file.py>`` line (whole module fails to
        collect, no ``::``) yields the bare file path as the isolation
        target."""
        from orchestrator import verify as verify_module

        output = 'ERROR orchestrator/tests/test_x.py - ImportError: boom\n'
        assert verify_module._extract_failing_test_ids(output) == [
            'orchestrator/tests/test_x.py',
        ]

    def test_extracts_both_failed_and_error_node_ids_in_first_seen_order(self) -> None:
        """A mixed short-test-summary block — a genuine ERROR alongside a
        load-induced FAILED flake — surfaces BOTH node-ids. This is the
        scenario behind the robustness-masking finding: extracting only the
        FAILED id would let an isolated re-run and pass on just that
        test, suppressing the alarm while never re-running (and thus
        masking) the real ERROR."""
        from orchestrator import verify as verify_module

        output = (
            'FAILED orchestrator/tests/test_x.py::test_flaky - AssertionError: boom\n'
            'ERROR orchestrator/tests/test_y.py::test_setup_broken - Exception: boom\n'
        )
        assert verify_module._extract_failing_test_ids(output) == [
            'orchestrator/tests/test_x.py::test_flaky',
            'orchestrator/tests/test_y.py::test_setup_broken',
        ]

    def test_extracts_node_id_from_xdist_worker_crash_notice(self) -> None:
        """An explicit "crashed while running '<nodeid>'" notice yields the
        quoted node-id."""
        from orchestrator import verify as verify_module

        output = "worker 'gw3' crashed while running 'tests/test_a.py::test_b'\n"
        assert verify_module._extract_failing_test_ids(output) == [
            'tests/test_a.py::test_b',
        ]

    def test_extracts_node_id_preceding_node_down_marker(self) -> None:
        """When no explicit "crashed while running" phrasing is present, the
        in-progress node-id line immediately preceding a
        "[gwN] node down: Not properly terminated" marker is recovered."""
        from orchestrator import verify as verify_module

        output = (
            'tests/test_a.py::test_b\n'
            '[gw3] node down: Not properly terminated\n'
        )
        assert verify_module._extract_failing_test_ids(output) == [
            'tests/test_a.py::test_b',
        ]

    def test_deduplicates_preserving_first_seen_order(self) -> None:
        """Repeated node-ids (e.g. FAILED line + a later re-mention) collapse
        to one entry, in first-seen order."""
        from orchestrator import verify as verify_module

        output = (
            'FAILED orchestrator/tests/test_x.py::test_y\n'
            'FAILED orchestrator/tests/test_a.py::test_b\n'
            'FAILED orchestrator/tests/test_x.py::test_y\n'
        )
        assert verify_module._extract_failing_test_ids(output) == [
            'orchestrator/tests/test_x.py::test_y',
            'orchestrator/tests/test_a.py::test_b',
        ]

    def test_returns_empty_list_for_non_test_failure(self) -> None:
        """A pure lint (ruff) error block has no pytest node-ids."""
        from orchestrator import verify as verify_module

        ruff_output = (
            'orchestrator/src/orchestrator/foo.py:12:5: F401 unused import\n'
            'Found 1 error.\n'
        )
        assert verify_module._extract_failing_test_ids(ruff_output) == []

    def test_returns_empty_list_for_unparseable_worker_crash(self) -> None:
        """A node-down marker with no adjacent node-id-shaped line yields []
        rather than a guessed/garbage id."""
        from orchestrator import verify as verify_module

        opaque_crash_output = (
            'Something bad happened.\n'
            '[gw3] node down: Not properly terminated\n'
        )
        assert verify_module._extract_failing_test_ids(opaque_crash_output) == []

    def test_returns_empty_list_for_falsy_output(self) -> None:
        from orchestrator import verify as verify_module

        assert verify_module._extract_failing_test_ids('') == []


# ---------------------------------------------------------------------------
# task-3095 step-1: verify._group_node_ids_by_subproject
#
# _group_node_ids_by_subproject(worktree, module_configs, node_ids, *,
# log_label) -> dict[str, list[str]] | None
#
# Pure node-id -> subproject existence mapper, shared by every isolated
# re-run so the tree carries one copy (INV-5). Returns None for any unmapped
# node-id (the caller's fail-safe signal); WARNs and takes the first
# candidate on an ambiguous match.
# ---------------------------------------------------------------------------

# A bare, subproject-*relative* node-id (no baked-in prefix) that exists
# under TWO discovered subprojects — the ambiguous-mapping edge case (task
# 2370 amendment, suggestion #5).
AMBIGUOUS_NODE_ID = 'tests/test_dup.py::test_dup'

_PROJECT_LAYOUT_AMBIGUOUS = {
    'alpha/orchestrator.yaml': (
        'test_command: "uv run --project alpha --directory alpha pytest tests/ --tb=short -q"\n'
    ),
    'alpha/tests/test_dup.py': 'def test_dup():\n    pass\n',
    'beta/orchestrator.yaml': (
        'test_command: "uv run --project beta --directory beta pytest tests/ --tb=short -q"\n'
    ),
    'beta/tests/test_dup.py': 'def test_dup():\n    pass\n',
}

# Two subprojects owning DISTINCT test files — the "group separately" case.
_GROUP_PROJECT_LAYOUT_TWO = {
    'alpha/orchestrator.yaml': (
        'test_command: "uv run --project alpha --directory alpha pytest tests/ --tb=short -q"\n'
    ),
    'alpha/tests/test_a.py': 'def test_a():\n    pass\n',
    'beta/orchestrator.yaml': (
        'test_command: "uv run --project beta --directory beta pytest tests/ --tb=short -q"\n'
    ),
    'beta/tests/test_b.py': 'def test_b():\n    pass\n',
}


def _materialize(root: Path, layout: dict[str, str]) -> None:
    """Write *layout* (relpath -> content) under *root*."""
    for relpath, content in layout.items():
        p = root / relpath
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content)


class TestGroupNodeIdsBySubproject:
    """task-3095 step-1: the extracted pure node-id -> subproject mapper.

    Its live callers are the main probe and the merge-gate flake engine
    (verify.py::_rerun_groups and verify.py::_node_ids_by_module).
    """

    @staticmethod
    def _discover(root: Path):
        from orchestrator.config import discover_module_configs

        return discover_module_configs(root)

    @staticmethod
    def _group(root: Path, module_configs, node_ids: list[str], *, log_label: str = 'unit'):
        from orchestrator import verify as verify_module

        return verify_module._group_node_ids_by_subproject(
            root, module_configs, node_ids, log_label=log_label,
        )

    def test_subproject_relative_node_id_resolves_to_qualified_id(
        self, tmp_path: Path
    ) -> None:
        """(a) A bare subproject-relative node-id resolves to its owning
        prefix, and the returned id is PREFIX-QUALIFIED (worktree-root
        relative) so the scoped re-run command names a real path."""
        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)

        groups = self._group(tmp_path, mcs, ['tests/test_a.py::test_a'])

        assert groups == {'alpha': ['alpha/tests/test_a.py::test_a']}, groups

    def test_prefix_qualified_node_id_passes_through_unchanged(
        self, tmp_path: Path
    ) -> None:
        """(b) An ALREADY prefix-qualified node-id maps to that prefix and is
        returned verbatim (never double-prefixed)."""
        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)

        groups = self._group(tmp_path, mcs, ['beta/tests/test_b.py::test_b'])

        assert groups == {'beta': ['beta/tests/test_b.py::test_b']}, groups

    def test_node_ids_group_by_owning_subproject_preserving_order(
        self, tmp_path: Path
    ) -> None:
        """(c) Node-ids owned by different subprojects land in separate
        groups, with input order preserved WITHIN each group."""
        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)

        groups = self._group(
            tmp_path,
            mcs,
            [
                'tests/test_a.py::test_one',
                'tests/test_b.py::test_two',
                'tests/test_a.py::test_three',
            ],
        )

        assert groups == {
            'alpha': [
                'alpha/tests/test_a.py::test_one',
                'alpha/tests/test_a.py::test_three',
            ],
            'beta': ['beta/tests/test_b.py::test_two'],
        }, groups

    def test_unmapped_node_id_returns_none(self, tmp_path: Path) -> None:
        """(d) A node-id whose file exists under NO discovered subproject
        returns the None sentinel — the caller's fail-safe signal. One bad
        node-id poisons the whole batch (no partial guessing)."""
        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)

        groups = self._group(
            tmp_path,
            mcs,
            ['tests/test_a.py::test_a', 'tests/test_nonexistent.py::test_ghost'],
        )

        assert groups is None, f'Expected None for an unmapped node-id, got {groups!r}'

    def test_ambiguous_node_id_takes_first_and_warns(self, tmp_path: Path) -> None:
        """(e) A relpath existing under TWO subprojects resolves to the FIRST
        by module_configs iteration order and emits a WARNING naming both
        candidate prefixes AND the caller's *log_label* (so the log line
        attributes to the right call site)."""
        from orchestrator import verify as verify_module

        _materialize(tmp_path, _PROJECT_LAYOUT_AMBIGUOUS)
        mcs = self._discover(tmp_path)
        assert list(mcs) == ['alpha', 'beta'], f'fixture precondition: {list(mcs)}'

        with patch.object(verify_module, 'logger') as mock_logger:
            groups = self._group(
                tmp_path, mcs, [AMBIGUOUS_NODE_ID], log_label='my-call-site',
            )

        assert groups == {'alpha': [f'alpha/{AMBIGUOUS_NODE_ID}']}, groups

        warned = False
        for call in mock_logger.warning.call_args_list:
            args = call.args
            msg = (args[0] % args[1:]) if len(args) > 1 else args[0]
            if 'alpha' in msg and 'beta' in msg and 'my-call-site' in msg:
                warned = True
                break
        assert warned, (
            'Expected a WARNING naming both candidate prefixes and the '
            f'log_label; got calls={mock_logger.warning.call_args_list!r}'
        )

    def test_empty_node_ids_returns_empty_dict_not_none(self, tmp_path: Path) -> None:
        """(f) An empty node-id list is NOT the unmapped sentinel — it returns
        an empty dict, so callers distinguish "nothing to run" from
        "unmappable" via their own cheap early-out."""
        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)

        groups = self._group(tmp_path, mcs, [])

        assert groups == {}, f'Expected {{}} for an empty node-id list, got {groups!r}'

    def test_empty_prefix_config_is_not_a_universal_matcher(
        self, tmp_path: Path
    ) -> None:
        """(g) A ModuleConfig keyed on prefix='' must not match every node-id
        (pathlib drops the empty component) nor yield a '/'-leading qualified
        id: it is skipped with a WARNING, real prefixes still map unambiguously,
        and an id only the empty prefix could own is unmapped (None). The
        WARNING names the caller's log_label and the stray config's
        test_command, once per call."""
        from orchestrator import verify as verify_module

        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)
        stray = ModuleConfig(prefix='', test_command='pytest stray-root')
        expected_warning_args = [('unit', 'pytest stray-root')]

        with patch.object(verify_module, 'logger') as mock_logger:
            groups = self._group(
                tmp_path, {'': stray, **mcs}, ['tests/test_a.py::test_a'],
            )
        assert groups == {'alpha': ['alpha/tests/test_a.py::test_a']}, groups
        assert [
            call.args[1:] for call in mock_logger.warning.call_args_list
        ] == expected_warning_args, mock_logger.warning.call_args_list

        with patch.object(verify_module, 'logger') as mock_logger:
            only_empty = self._group(
                tmp_path, {'': stray}, ['tests/test_a.py::test_a'],
            )
        assert only_empty is None, only_empty
        assert [
            call.args[1:] for call in mock_logger.warning.call_args_list
        ] == expected_warning_args, mock_logger.warning.call_args_list

    def test_empty_prefix_config_does_not_warn_without_node_ids(
        self, tmp_path: Path
    ) -> None:
        """(h) With nothing to map, the empty-prefix config is never consulted,
        so it costs no WARNING and the result stays ``{}``."""
        from orchestrator import verify as verify_module

        _materialize(tmp_path, _GROUP_PROJECT_LAYOUT_TWO)
        mcs = self._discover(tmp_path)
        stray = ModuleConfig(prefix='', test_command='pytest stray-root')

        with patch.object(verify_module, 'logger') as mock_logger:
            groups = self._group(tmp_path, {'': stray, **mcs}, [])

        assert groups == {}, groups
        mock_logger.warning.assert_not_called()
