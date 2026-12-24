"""The root control: a red verify's failing test checks, mapped to files and re-run on the root commit alone.

Contract: plans/rotating-merge-test-schedule-prd.md §6.6. This module holds no lane state. It
is the one home of the test-id -> :class:`FileCheck` mapping that the arm, the control-run row
and the control share.

:func:`run_control` returns ``culprit_scan.run_tree``'s TreeRun unchanged, so its statuses are
keyed by each FileCheck's :attr:`FileCheck.run_check` (the root-qualified id); read them back
through :func:`failed_twice` and :func:`control_run_data`. It never raises but for a
cancellation, which propagates once its worktree is removed.
"""
from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from shared.merge_evidence import Check, CheckKind

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.known_red_wire import CoveredCheck
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem, TreeRun, run_tree
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    Leg,
    VerifyUnit,
    module_leg_of,
    red_module_legs,
)


class FileCheckViolation(ValueError):
    """A FileCheck whose check is not a test, or whose file is not the test id's file."""


def _file_part(test_id: str) -> str:
    return test_id.split('::', 1)[0]


@dataclass(frozen=True)
class FileCheck:
    """One failing test: *check* carries its module-relative test id, *file* its repo-relative file."""

    check: Check
    file: str

    def __post_init__(self) -> None:
        if self.check.kind is not CheckKind.TEST or not self.check.test_id:
            raise FileCheckViolation(
                f'a FileCheck needs a test check: got kind={self.check.kind.value} '
                f'module={self.check.module!r} for file {self.file!r}',
            )
        part = _file_part(self.check.test_id)
        if self.file != part and not self.file.endswith(f'/{part}'):
            raise FileCheckViolation(
                f'file {self.file!r} does not end with the file of test id {self.check.test_id!r}',
            )

    @property
    def test_id(self) -> str:
        """The module-relative test id."""
        assert self.check.test_id is not None  # __post_init__ guarantees a test check
        return self.check.test_id

    @property
    def module(self) -> str | None:
        """The module prefix of *file*; None for a file of the root module."""
        prefix = self.file[: -len(_file_part(self.test_id))].rstrip('/')
        return prefix or None

    @property
    def covered(self) -> CoveredCheck:
        """This check as a runner sees it in a known-red cover (known_red_wire.py)."""
        return CoveredCheck(module=self.module, test_id=self.test_id, file=self.file)

    @classmethod
    def of_covered(cls, covered: CoveredCheck) -> FileCheck:
        """The check a runner named in a cover or in ``VerifyResult.over_known_red``."""
        return cls(Check(CheckKind.TEST, None, covered.test_id), covered.file)

    @property
    def run_check(self) -> Check:
        """The root-qualified check the control runs: it maps to exactly this file's module."""
        module = self.module
        return self.check if module is None else Check(CheckKind.TEST, None, f'{module}/{self.test_id}')


def _deepest_prefix(file_part: str, modules: Iterable[str]) -> str | None:
    owning = [module for module in modules if file_part.startswith(f'{module}/')]
    return max(owning, key=len) if owning else None


def _file_check_of(check: Check, modules: frozenset[str]) -> FileCheck | None:
    if check.kind is not CheckKind.TEST or not check.test_id:
        return None
    test_id = check.test_id
    part = _file_part(test_id)
    owner = _deepest_prefix(part, modules)
    if owner is not None:
        return FileCheck(Check(CheckKind.TEST, None, test_id[len(owner) + 1:]), part)
    if len(modules) == 1:
        (module,) = modules
        return FileCheck(check, f'{module}/{part}')
    return None


def file_checks_of(checks: Sequence[Check], red_test_modules: frozenset[str]) -> tuple[FileCheck, ...] | None:
    """*checks* as FileChecks, or None when any one cannot be mapped to exactly one file.

    A test id led by a red test module's prefix is root-qualified (the deepest such
    module owns it); otherwise it is module-relative and maps only when exactly one
    module's test leg ran red. A non-test check is unmappable.
    """
    modules = frozenset(red_test_modules) - {GLOBAL_MODULE}
    mapped = tuple(_file_check_of(check, modules) for check in checks)
    if any(file_check is None for file_check in mapped):
        return None
    return tuple(file_check for file_check in mapped if file_check is not None)


def red_test_modules(units: Iterable[VerifyUnit] | None) -> frozenset[str]:
    """The modules whose test leg ran red in *units*; none when no units were recorded."""
    legs = filter(None, map(module_leg_of, red_module_legs(units or ())))
    return frozenset(module for module, leg in legs if leg is Leg.TEST)


def result_red_test_modules(result: VerifyResult | None) -> frozenset[str]:
    """The modules whose test leg ran red in *result*; none for no result."""
    return frozenset() if result is None else red_test_modules(result.units)


#: At most this many checks are written on one control_run row; the rest are counted.
CHECKS_CAP = 20

#: The tree name the control's TreeRun carries.
ROOT_TREE = 'root'


async def run_control(
    git_ops: GitOps,
    config: OrchestratorConfig,
    module_configs: Mapping[str, ModuleConfig],
    sha: str,
    checks: Collection[FileCheck],
    *,
    budget_secs: float,
) -> TreeRun:
    """Run *checks* on *sha* alone, each failure twice, within *budget_secs*; never raises but for a cancellation."""
    return await run_tree(
        git_ops,
        config,
        module_configs,
        sha,
        [check.run_check for check in checks],
        budget_secs=budget_secs,
        tree=ROOT_TREE,
        red_test_modules=frozenset(check.module for check in checks if check.module),
    )


def failed_twice(run: TreeRun, checks: Collection[FileCheck]) -> frozenset[FileCheck]:
    """The members of *checks* that read FAIL on both of *run*'s runs."""
    return frozenset(
        check for check in checks
        if run.statuses.get(check.run_check) is CheckStatus.FAIL
        and run.confirm.get(check.run_check) is CheckStatus.FAIL
    )


def _status_name(status: CheckStatus | None) -> str | None:
    return None if status is None else status.name


def _check_entry(run: TreeRun, check: FileCheck) -> dict[str, Any]:
    status = run.statuses.get(check.run_check)
    return {
        'file': check.file,
        'test_id': check.test_id,
        'module': check.module,
        # A check the tree never ran (it had a problem first) reads ERROR.
        'status': _status_name(status) or CheckStatus.ERROR.name,
        'confirm': _status_name(run.confirm.get(check.run_check)) if status is not None else None,
    }


def control_run_data(
    run: TreeRun,
    checks: Collection[FileCheck],
    *,
    mode: str,
    detached: bool,
    sha: str,
    request_id: str | None,
    budget_secs: float,
    armed: int,
) -> dict[str, Any]:
    """The ``control_run`` event's data: exactly the keys task 12435 fixes, statuses as CheckStatus names."""
    ordered = sorted(checks, key=lambda check: (check.file, check.test_id))
    return {
        'mode': mode,
        'detached': detached,
        'sha': sha,
        'request_id': request_id,
        'checks': [_check_entry(run, check) for check in ordered[:CHECKS_CAP]],
        'checks_overflow': max(0, len(ordered) - CHECKS_CAP),
        'secs': run.secs,
        'budget_secs': budget_secs,
        'over_budget': run.problem is TreeProblem.OVER_BUDGET,
        'problem': None if run.problem is None else run.problem.value,
        'failed_twice': len(failed_twice(run, ordered)),
        'armed': armed,
    }
