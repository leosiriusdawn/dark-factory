"""``orchestrator.verify.run_leg_alone``: one module leg run alone on a real tree, through its public seam."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from pathlib import Path

import pytest
from _culprit_scan_repo import make_config
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT

from orchestrator.config import ModuleConfig
from orchestrator.verify import LegAloneRun, LegVerdict, run_leg_alone
from orchestrator.verify_evidence import Leg

pytestmark = [pytest.mark.medium, pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)]

_BAD_LINT = 'test ! -e pkg/bad_lint.txt'
_BAD_TYPE = 'test ! -e pkg/bad_type.txt'
_DISK_FULL = "echo 'OSError: [Errno 28] No space left on device' >&2; exit 1"


def _tree(tmp_path: Path, *bad: str) -> Path:
    tree = tmp_path / 'tree'
    (tree / 'pkg').mkdir(parents=True)
    for name in bad:
        (tree / 'pkg' / name).write_text('red\n', encoding='utf-8')
    return tree


def _module(**overrides: str | float | None) -> ModuleConfig:
    """Module ``pkg``: its test passes, its lint and type legs fail on ``bad_lint.txt``/``bad_type.txt``."""
    clean = ModuleConfig(prefix='pkg', test_command='true', lint_command=_BAD_LINT, type_check_command=_BAD_TYPE)
    return dataclasses.replace(clean, **overrides)


def _run(tree: Path, module: ModuleConfig, leg: Leg) -> LegAloneRun:
    return asyncio.run(run_leg_alone(tree, make_config(tree), module, leg))


class TestRunLegAlone:
    def test_a_clean_leg_passes(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path), _module(), Leg.LINT)

        assert run.verdict is LegVerdict.PASSED
        assert run.verify is not None
        assert run.verify.passed

    @pytest.mark.parametrize(('leg', 'bad', 'category'), [
        (Leg.LINT, 'bad_lint.txt', 'lint_error'),
        (Leg.TYPE, 'bad_type.txt', 'type_error'),
    ])
    def test_a_red_leg_fails_with_its_category_and_a_report(
        self, tmp_path: Path, leg: Leg, bad: str, category: str,
    ) -> None:
        run = _run(_tree(tmp_path, bad), _module(), leg)

        assert run.verdict is LegVerdict.FAILED
        assert run.verify is not None
        assert run.verify.category == category
        assert run.verify.failure_report()

    def test_only_the_named_leg_runs(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path, 'bad_lint.txt'), _module(test_command='false'), Leg.TYPE)

        assert run.verdict is LegVerdict.PASSED
        assert run.verify is not None
        assert [u.unit for u in run.verify.units or ()] == ['module:pkg:type']

    def test_a_module_with_no_command_for_the_leg_gives_no_verdict(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path), _module(type_check_command=None), Leg.TYPE)

        assert run == LegAloneRun(verdict=LegVerdict.NO_VERDICT, verify=None)

    @pytest.mark.timing(reason='the leg timeout expiring is the behaviour under test')
    def test_a_leg_that_times_out_gives_no_verdict(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path), _module(lint_command='sleep 30', verify_command_timeout_secs=1), Leg.LINT)

        assert run.verdict is LegVerdict.NO_VERDICT
        assert run.verify is not None
        assert run.verify.timed_out

    def test_a_leg_that_hits_a_full_disk_gives_no_verdict_with_its_run(self, tmp_path: Path) -> None:
        run = _run(_tree(tmp_path), _module(lint_command=_DISK_FULL), Leg.LINT)

        assert run.verdict is LegVerdict.NO_VERDICT
        assert run.verify is not None
        assert run.verify.category == 'disk_full'

    def test_a_run_that_raises_gives_no_verdict_and_no_run(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        tree = _tree(tmp_path)
        unreachable = tree.with_name('tree\0nul')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            run = asyncio.run(run_leg_alone(unreachable, make_config(tree), _module(), Leg.LINT))

        assert run == LegAloneRun(verdict=LegVerdict.NO_VERDICT, verify=None)
        assert [r.exc_info[0] for r in caplog.records if r.exc_info] == [ValueError]
