"""The root control: a red verify's failing test checks, mapped to files and re-run on the root commit alone.

Contract: plans/rotating-merge-test-schedule-prd.md §6.6. This module holds no lane state. It
is the one home of the test-id -> :class:`FileCheck` mapping that the arm, the control-run row
and the control share.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from shared.merge_evidence import Check, CheckKind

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


def red_test_modules(units: Iterable[VerifyUnit]) -> frozenset[str]:
    """The modules whose test leg ran red in *units*."""
    legs = filter(None, map(module_leg_of, red_module_legs(units)))
    return frozenset(module for module, leg in legs if leg is Leg.TEST)
