"""What the narrow merge gate runs: narrow_gate_plan's command set (task 5411)."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence

import pytest
from _serial_recovery_helpers import ORCH_SHAPED_PYPROJECT

from orchestrator.config import ModuleConfig
from orchestrator.narrow_gate_class import (
    GateClassification,
    GateMiss,
    MergeGateResolution,
    MissReason,
)
from orchestrator.narrow_gate_config import NarrowCommandSet, NarrowGlobalCommands
from orchestrator.narrow_gate_plan import (
    NarrowGateDecision,
    global_form_module_config,
    module_test_lister,
    narrow_gate_plan,
)
from orchestrator.verify_artifact_consumers import BEHAVIOURAL_ARTIFACTS
from orchestrator.verify_cmd import parse_config_command, render
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import (
    PlannedRun,
    ScopeKind,
    VerifyPlan,
    planned_run_leg,
    scope_prefix_to_keyword,
    whole_tree_guard_family,
)

ORCH = ModuleConfig(
    prefix='orchestrator',
    test_command='cd orchestrator && uv run pytest',
    lint_command='cd orchestrator && uv run ruff check',
    type_check_command='cd orchestrator && uv run pyright',
)
SHARED = ModuleConfig(
    prefix='shared',
    test_command='cd shared && uv run pytest',
    lint_command='cd shared && uv run ruff check',
    type_check_command='cd shared && uv run pyright',
)
FUSED_MEMORY = ModuleConfig(
    prefix='fused-memory',
    test_command='uv run --directory fused-memory pytest tests/',
    lint_command='uv run --directory fused-memory ruff check',
    type_check_command='uv run --directory fused-memory pyright',
)
TESTS_SCRIPTS = ModuleConfig(
    prefix='tests/scripts',
    test_command='uv run --project shared pytest tests/scripts/',
    lint_command='uv run --project shared ruff check tests/scripts/',
    type_check_command='uv run --project shared pyright tests/scripts/',
)

# Seams stand in for verify.py's worktree lister and reader. Never build a lister by
# globbing a directory: the whole-tree census guard would read this module as a scanner.
_GUARD_SOURCE = (
    'import pytest\n'
    'pytestmark = pytest.mark.whole_tree_guard\n'
)
_DESELECTED_GUARD_SOURCE = (
    'import pytest\n'
    'pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.warm_lane_bash]\n'
)
GUARD_A = 'orchestrator/tests/test_guard_a.py'
GUARD_B = 'orchestrator/tests/test_guard_b.py'
PLAIN = 'orchestrator/tests/test_plain.py'
SHARED_GUARD = 'shared/tests/test_shared_guard.py'
SCRIPTS_PLAIN = 'tests/scripts/test_plain_script.py'

_CONTENTS = {
    GUARD_A: _GUARD_SOURCE,
    GUARD_B: _GUARD_SOURCE,
    PLAIN: 'def test_plain():\n    pass\n',
    SHARED_GUARD: _GUARD_SOURCE,
    SCRIPTS_PLAIN: 'def test_plain():\n    pass\n',
}
_TESTS_BY_PREFIX = {
    'orchestrator': [GUARD_A, GUARD_B, PLAIN],
    'shared': [SHARED_GUARD],
    'tests/scripts': [SCRIPTS_PLAIN],
}


def _reader(extra: dict[str, str] | None = None) -> Callable[[str], str | None]:
    contents = {**_CONTENTS, **(extra or {})}
    return contents.get


def _list_pkg_tests(prefix: str) -> list[str]:
    return list(_TESTS_BY_PREFIX.get(prefix, []))


def _plan(
    resolution: MergeGateResolution,
    paths: Sequence[str],
    modules: Sequence[ModuleConfig],
    reader: Callable[[str], str | None] | None = None,
) -> VerifyPlan | None:
    return narrow_gate_plan(
        resolution, paths, modules, list_pkg_tests=_list_pkg_tests, worktree_reader=reader or _reader(),
        global_commands=NarrowGlobalCommands(), workspace_crates={},
    )


_CRATES = {'crates/a': 'crate-a', 'crates/b': 'crate-b'}
_CHECK_DOCS = './scripts/check-docs.sh'
_DOCS_SET = NarrowCommandSet(test_command=_CHECK_DOCS)
_COMMENTS_SET = NarrowCommandSet(
    test_command='cargo test --doc --workspace', lint_command='cargo clippy --workspace --all-targets -- -D warnings',
)


def _global_plan(
    resolution: MergeGateResolution,
    paths: Sequence[str],
    *,
    docs: NarrowCommandSet = _DOCS_SET,
    comments: NarrowCommandSet = _COMMENTS_SET,
    modules: Sequence[ModuleConfig] = (),
    crates: Mapping[str, str] = _CRATES,
) -> VerifyPlan | None:
    return narrow_gate_plan(
        resolution, paths, modules, list_pkg_tests=_list_pkg_tests, worktree_reader=_reader(),
        global_commands=NarrowGlobalCommands(docs=docs, comments=comments), workspace_crates=crates,
    )


def _rendered(run: PlannedRun) -> str | None:
    return None if run.cmd is None else render(run.cmd)


def _run(plan: VerifyPlan | None, prefix: str, tool: str) -> PlannedRun:
    assert plan is not None
    [run] = [r for r in plan.runs if r.module_prefix == prefix and r.reason.startswith(f'{tool}:')]
    return run


def _consumers_of(artifact: str) -> tuple[str, ...]:
    [entry] = [e for e in BEHAVIOURAL_ARTIFACTS if artifact in e.globs]
    return entry.test_files


class TestDocsGate:

    def test_each_module_runs_its_guard_family_file_scoped(self) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['README.md', 'docs/a.md'], [ORCH, SHARED])

        orch = _run(plan, 'orchestrator', 'pytest')
        assert orch.scope_kind is ScopeKind.FILE_SCOPED
        assert orch.scoped_targets == (GUARD_A, GUARD_B)
        assert orch.cmd == scope_prefix_to_keyword('cd orchestrator && uv run pytest', 'pytest', [GUARD_A, GUARD_B])
        assert orch.reason.startswith('pytest: docs_gate:')
        shared = _run(plan, 'shared', 'pytest')
        assert (shared.scope_kind, shared.scoped_targets) == (ScopeKind.FILE_SCOPED, (SHARED_GUARD,))

    @pytest.mark.parametrize('tool', ['lint', 'pyright'])
    def test_lint_and_pyright_are_skipped_with_a_docs_gate_reason(self, tool: str) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['README.md'], [ORCH, SHARED])

        for prefix in ('orchestrator', 'shared'):
            run = _run(plan, prefix, tool)
            assert (run.scope_kind, run.cmd) == (ScopeKind.SKIPPED, None)
            assert run.reason.startswith(f'{tool}: docs_gate:')

    def test_a_touched_behavioural_artifact_adds_its_consumer_tests(self) -> None:
        artifact = 'skills/unblock-auto/SKILL.md'

        run = _run(_plan(MergeGateResolution.DOCS, [artifact], [ORCH]), 'orchestrator', 'pytest')

        expected = tuple(sorted({GUARD_A, GUARD_B, *_consumers_of(artifact)}))
        assert run.scope_kind is ScopeKind.FILE_SCOPED
        assert run.scoped_targets == expected
        assert run.cmd == scope_prefix_to_keyword('cd orchestrator && uv run pytest', 'pytest', list(expected))
        assert artifact in run.reason

    def test_a_full_suites_demand_runs_that_modules_full_suite(self) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['dark-factory-orchestrator.yaml'], [ORCH, TESTS_SCRIPTS])

        scripts = _run(plan, 'tests/scripts', 'pytest')
        assert scripts.scope_kind is ScopeKind.FULL_SUITE
        assert scripts.cmd == parse_config_command('uv run --project shared pytest tests/scripts/')
        assert scripts.scoped_targets == ()
        assert _run(plan, 'orchestrator', 'pytest').scoped_targets == (GUARD_A, GUARD_B)

    def test_a_module_with_no_family_and_no_demand_skips_pytest(self) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['README.md'], [ORCH, TESTS_SCRIPTS])

        run = _run(plan, 'tests/scripts', 'pytest')
        assert (run.scope_kind, run.cmd, run.scoped_targets) == (ScopeKind.SKIPPED, None, ())
        assert run.reason.startswith('pytest: docs_gate:')

    def test_a_root_run_modules_guard_run_keeps_its_xdist_and_timeout_flags(self) -> None:
        guard = 'tests/scripts/test_scripts_guard.py'
        root_run = ModuleConfig(
            prefix='tests/scripts',
            test_command='uv run --project shared pytest tests/scripts/ --tb=short -q --timeout=300 -n auto --dist loadgroup',
        )
        plan = narrow_gate_plan(
            MergeGateResolution.DOCS, ['README.md'], [root_run],
            list_pkg_tests=lambda prefix: [guard] if prefix == 'tests/scripts' else [],
            worktree_reader=_reader({guard: _GUARD_SOURCE}),
            global_commands=NarrowGlobalCommands(), workspace_crates={},
        )

        run = _run(plan, 'tests/scripts', 'pytest')
        assert (run.scope_kind, run.scoped_targets) == (ScopeKind.FILE_SCOPED, (guard,))
        assert run.cmd is not None
        for kept in ('-n', 'auto', '--dist', 'loadgroup', '--tb=short', '-q', '--timeout=300'):
            assert kept in run.cmd.base_flags
        assert run.cmd.targets == (guard,)

    def test_a_narrowed_selection_wholly_deselected_by_the_modules_marker_is_skipped(self) -> None:
        reader = _reader({
            'orchestrator/pyproject.toml': ORCH_SHAPED_PYPROJECT,
            GUARD_A: _DESELECTED_GUARD_SOURCE,
            GUARD_B: _DESELECTED_GUARD_SOURCE,
        })

        run = _run(_plan(MergeGateResolution.DOCS, ['README.md'], [ORCH, SHARED], reader), 'orchestrator', 'pytest')

        assert (run.scope_kind, run.cmd, run.scoped_targets) == (ScopeKind.SKIPPED, None, ())
        assert "'not warm_lane_bash'" in run.reason


class TestCommentsGate:

    _PY = ['orchestrator/tests/test_b.py', 'orchestrator/src/orchestrator/a.py']

    def test_a_module_owning_a_changed_py_scopes_lint_and_pyright_to_it(self) -> None:
        plan = _plan(MergeGateResolution.COMMENTS, ['README.md', *self._PY], [ORCH, SHARED])

        expected = sorted(self._PY)
        lint = _run(plan, 'orchestrator', 'lint')
        assert (lint.scope_kind, lint.scoped_targets) == (ScopeKind.FILE_SCOPED, tuple(expected))
        assert lint.cmd == scope_prefix_to_keyword('cd orchestrator && uv run ruff check', 'ruff check', expected)
        assert lint.reason.startswith('lint: comments_gate:')
        pyright = _run(plan, 'orchestrator', 'pyright')
        assert (pyright.scope_kind, pyright.scoped_targets) == (ScopeKind.FILE_SCOPED, tuple(expected))
        assert pyright.cmd == scope_prefix_to_keyword('cd orchestrator && uv run pyright', 'pyright', expected)

    def test_the_pytest_slot_is_the_docs_gates(self) -> None:
        plan = _plan(MergeGateResolution.COMMENTS, self._PY, [ORCH])

        run = _run(plan, 'orchestrator', 'pytest')
        assert (run.scope_kind, run.scoped_targets) == (ScopeKind.FILE_SCOPED, (GUARD_A, GUARD_B))
        assert run.reason.startswith('pytest: comments_gate:')

    @pytest.mark.parametrize('tool', ['lint', 'pyright'])
    def test_a_module_owning_no_changed_py_keeps_lint_and_pyright_skipped(self, tool: str) -> None:
        run = _run(_plan(MergeGateResolution.COMMENTS, self._PY, [ORCH, SHARED]), 'shared', tool)

        assert (run.scope_kind, run.cmd) == (ScopeKind.SKIPPED, None)
        assert run.reason.startswith(f'{tool}: comments_gate:')

    def test_a_comments_only_change_to_a_served_description_module_runs_its_budget_test(self) -> None:
        tools_py = 'fused-memory/src/fused_memory/server/tools.py'
        budget_test = 'fused-memory/tests/test_fused_memory_tool_description_budget.py'
        plan = _plan(MergeGateResolution.COMMENTS, [tools_py], [ORCH, FUSED_MEMORY])

        run = _run(plan, 'fused-memory', 'pytest')
        assert (run.scope_kind, run.scoped_targets) == (ScopeKind.FILE_SCOPED, (budget_test,))
        assert run.cmd == scope_prefix_to_keyword(
            'uv run --directory fused-memory pytest tests/', 'pytest', [budget_test],
        )
        assert tools_py in run.reason
        lint = _run(plan, 'fused-memory', 'lint')
        assert (lint.scope_kind, lint.scoped_targets) == (ScopeKind.FILE_SCOPED, (tools_py,))

    def test_a_py_owned_by_no_module_has_no_narrow_plan(self) -> None:
        assert _plan(MergeGateResolution.COMMENTS, ['setup.py', *self._PY], [ORCH, SHARED]) is None

    def test_a_comment_checked_path_in_a_language_the_module_form_cannot_check_has_no_narrow_plan(self) -> None:
        paths = ['orchestrator/src/orchestrator/x.py', 'crates/a/src/lib.rs', 'docs/a.md']

        assert _plan(MergeGateResolution.COMMENTS, paths, [ORCH, SHARED]) is None


class TestPlanShape:

    def test_an_empty_command_set_is_never_narrow(self) -> None:
        assert _plan(MergeGateResolution.DOCS, ['README.md'], [TESTS_SCRIPTS]) is None
        assert _plan(MergeGateResolution.DOCS, ['README.md'], []) is None

    def test_the_full_gate_has_no_narrow_plan_to_build(self) -> None:
        with pytest.raises(ValueError, match='full_gate'):
            _plan(MergeGateResolution.FULL, ['README.md'], [ORCH])

    @pytest.mark.parametrize('resolution', [MergeGateResolution.DOCS, MergeGateResolution.COMMENTS])
    def test_every_run_keeps_its_leg_and_the_scoped_targets_invariant(self, resolution: MergeGateResolution) -> None:
        plan = _plan(resolution, ['README.md', 'orchestrator/src/orchestrator/a.py'], [ORCH, SHARED, TESTS_SCRIPTS])

        assert plan is not None
        assert len(plan.runs) == 9
        for run in plan.runs:
            assert planned_run_leg(run) is not None, run.reason
            assert (run.scope_kind is ScopeKind.FILE_SCOPED) == bool(run.scoped_targets), run

    @pytest.mark.parametrize('resolution', [MergeGateResolution.DOCS, MergeGateResolution.COMMENTS])
    def test_every_global_form_run_keeps_its_leg_and_the_scoped_targets_invariant(
        self, resolution: MergeGateResolution,
    ) -> None:
        plan = _global_plan(resolution, ['README.md', 'crates/a/src/lib.rs'])

        assert plan is not None
        assert len(plan.runs) == 3
        for run in plan.runs:
            assert planned_run_leg(run) is not None, run.reason
            assert (run.scope_kind is ScopeKind.FILE_SCOPED) == bool(run.scoped_targets), run


class TestGlobalForm:

    def test_the_docs_gate_runs_the_docs_set_verbatim(self) -> None:
        plan = _global_plan(MergeGateResolution.DOCS, ['README.md', 'docs/x.md'])

        assert plan is not None
        assert [run.module_prefix for run in plan.runs] == ['', '', '']
        test = _run(plan, '', 'pytest')
        assert (_rendered(test), test.scope_kind, test.scoped_targets) == (_CHECK_DOCS, ScopeKind.FULL_SUITE, ())
        for tool, slot in (('lint', 'lint_command'), ('pyright', 'type_check_command')):
            run = _run(plan, '', tool)
            assert (run.cmd, run.scope_kind, run.scoped_targets) == (None, ScopeKind.SKIPPED, ())
            assert slot in run.reason
        assert [planned_run_leg(run) for run in plan.runs] == [Leg.TEST, Leg.LINT, Leg.TYPE]

    def test_an_empty_docs_set_has_no_docs_plan(self) -> None:
        assert _global_plan(MergeGateResolution.DOCS, ['README.md'], docs=NarrowCommandSet()) is None

    def test_the_comments_gate_chains_the_docs_and_crate_scoped_comments_commands(self) -> None:
        plan = _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs', 'docs/x.md'])

        test = _run(plan, '', 'pytest')
        assert _rendered(test) == './scripts/check-docs.sh && cargo test --doc -p crate-a'
        lint = _run(plan, '', 'lint')
        assert _rendered(lint) == 'cargo clippy -p crate-a --all-targets -- -D warnings'
        for run in (test, lint):
            assert (run.scope_kind, run.scoped_targets) == (ScopeKind.FILE_SCOPED, ('crates/a/src/lib.rs',))
        assert _run(plan, '', 'pyright').scope_kind is ScopeKind.SKIPPED

    def test_a_comments_command_without_workspace_runs_verbatim(self) -> None:
        comments = NarrowCommandSet(lint_command='./scripts/ptodo-check.sh')

        plan = _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs'], comments=comments)

        lint = _run(plan, '', 'lint')
        assert _rendered(lint) == './scripts/ptodo-check.sh'
        assert (lint.scope_kind, lint.scoped_targets) == (ScopeKind.FULL_SUITE, ())

    def test_a_comments_gate_slot_with_only_a_docs_command_runs_it_verbatim(self) -> None:
        docs = NarrowCommandSet(test_command=_CHECK_DOCS, lint_command='./scripts/lint-docs.sh')
        comments = NarrowCommandSet(test_command='cargo test --doc --workspace')

        plan = _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs'], docs=docs, comments=comments)

        lint = _run(plan, '', 'lint')
        assert (_rendered(lint), lint.scope_kind, lint.scoped_targets) == (
            './scripts/lint-docs.sh', ScopeKind.FULL_SUITE, (),
        )

    def test_rs_files_under_two_crates_scope_to_both(self) -> None:
        plan = _global_plan(MergeGateResolution.COMMENTS, ['crates/b/src/lib.rs', 'crates/a/src/lib.rs'])

        lint = _run(plan, '', 'lint')
        assert _rendered(lint) == 'cargo clippy -p crate-a -p crate-b --all-targets -- -D warnings'
        assert lint.scoped_targets == ('crates/a/src/lib.rs', 'crates/b/src/lib.rs')

    def test_an_rs_under_no_crate_has_no_narrow_plan(self) -> None:
        assert _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs', 'build.rs']) is None

    def test_a_comment_checked_py_has_no_narrow_plan(self) -> None:
        assert _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs', 'scripts/x.py']) is None

    def test_an_empty_comments_set_has_no_comments_plan(self) -> None:
        assert _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs'], comments=NarrowCommandSet()) is None

    def test_a_registered_module_ignores_the_global_commands(self) -> None:
        paths = ['README.md', 'orchestrator/src/orchestrator/a.py']

        for resolution in (MergeGateResolution.DOCS, MergeGateResolution.COMMENTS):
            assert _global_plan(resolution, paths, modules=[ORCH, SHARED]) == _plan(resolution, paths, [ORCH, SHARED])

    def test_a_global_plan_executes_as_one_global_module_config(self) -> None:
        plan = _global_plan(MergeGateResolution.COMMENTS, ['crates/a/src/lib.rs'])
        assert plan is not None

        assert global_form_module_config(plan) == ModuleConfig(
            prefix='',
            test_command='./scripts/check-docs.sh && cargo test --doc -p crate-a',
            lint_command='cargo clippy -p crate-a --all-targets -- -D warnings',
            type_check_command=None,
        )


class TestWholeTreeGuardFamily:

    def test_it_is_public_and_sorted(self) -> None:
        assert whole_tree_guard_family(('orchestrator',), _list_pkg_tests, _reader()) == (GUARD_A, GUARD_B)

    def test_no_lister_enumerates_nothing(self) -> None:
        assert whole_tree_guard_family(('orchestrator',), None, _reader()) == ()


class TestNarrowGateDecision:

    _MISS = GateMiss(MissReason.NOT_ALLOWLISTED, 'pyproject.toml')

    def test_full_carries_its_miss_and_no_plan(self) -> None:
        decision = NarrowGateDecision.full(self._MISS, ['pyproject.toml'])

        assert (decision.resolution, decision.miss, decision.plan) == (MergeGateResolution.FULL, self._MISS, None)
        assert decision.changed_paths == ('pyproject.toml',)

    def test_a_narrow_decision_carries_its_plan(self) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['README.md'], [ORCH])
        assert plan is not None

        decision = NarrowGateDecision(GateClassification(MergeGateResolution.DOCS), plan, ('README.md',))

        assert decision.plan is plan

    @pytest.mark.parametrize(('resolution', 'miss', 'with_plan'), [
        (MergeGateResolution.DOCS, None, False),
        (MergeGateResolution.COMMENTS, _MISS, True),
        (MergeGateResolution.FULL, None, False),
        (MergeGateResolution.FULL, _MISS, True),
    ])
    def test_an_inconsistent_decision_is_refused(
        self, resolution: MergeGateResolution, miss: GateMiss | None, with_plan: bool,
    ) -> None:
        plan = _plan(MergeGateResolution.DOCS, ['README.md'], [ORCH]) if with_plan else None

        with pytest.raises(ValueError, match=resolution.value):
            NarrowGateDecision(GateClassification(resolution, miss), plan)


class TestModuleTestLister:

    _TREE = (
        'orchestrator/src/orchestrator/verify.py',
        'orchestrator/tests/test_a.py',
        'orchestrator/tests/conftest.py',
        'orchestrator/tests/_helpers.py',
        'tests/scripts/test_line_pin_policy.py',
        'tests/repo_guards/test_design_invariants_consistency.py',
        'tests/repo_guards/nested/test_inner.py',
        'scripts/tests/test_codebook.py',
        'README.md',
        'test_root_level.py',
    )

    def test_a_module_lists_its_collectable_tests_wherever_they_sit(self) -> None:
        lister = module_test_lister(self._TREE, ['orchestrator', 'tests/scripts', 'scripts'])

        assert lister('orchestrator') == ['orchestrator/tests/test_a.py']
        assert lister('tests/scripts') == ['tests/scripts/test_line_pin_policy.py']
        assert lister('scripts') == ['scripts/tests/test_codebook.py']
        assert lister('unregistered') == []

    def test_a_nested_module_owns_its_own_tests(self) -> None:
        lister = module_test_lister(self._TREE, ['tests/repo_guards', 'tests/repo_guards/nested'])

        assert lister('tests/repo_guards') == ['tests/repo_guards/test_design_invariants_consistency.py']
        assert lister('tests/repo_guards/nested') == ['tests/repo_guards/nested/test_inner.py']
