"""What the main probe says about a failing verify: whether bare main fails it alike, or nothing.

- PREEXISTING: bare main fails the same way, at the carried sha.
- NOT_MAIN: the probe answered and main does not fail that way; the failure is the branch's.
- DROPPED: the probe could not answer (no main sha, no probe worktree, a probe run raised).

Only an answer, PREEXISTING or NOT_MAIN, settles the merge test schedule's would-leaks
(plans/rotating-merge-test-schedule-prd.md §6.5); a dropped probe leaves them open.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class MainProbeAnswer(StrEnum):
    PREEXISTING = 'preexisting'
    NOT_MAIN = 'not_main'
    DROPPED = 'dropped'


@dataclass(frozen=True)
class MainProbeVerdict:
    """The probe's answer; *main_sha* is the sha main was probed at, carried exactly when PREEXISTING.

    *failed_twice_on_main* is the inherited probe decision's repo-relative ids main failed twice; only
    PREEXISTING carries any. ``verify.py::main_probe_verdict`` says what each probe path puts there.

    *fails_only_alone* says main's recorded whole-suite run did not fail those tests and each failed twice by
    itself, so a green suite on main does not by itself refute the verdict.
    """

    answer: MainProbeAnswer
    main_sha: str = ''
    failed_twice_on_main: frozenset[str] = frozenset()
    fails_only_alone: bool = False

    def __post_init__(self) -> None:
        if bool(self.main_sha) != (self.answer is MainProbeAnswer.PREEXISTING):
            raise ValueError(
                'a main probe verdict carries a main sha exactly when it is preexisting: '
                f'answer={self.answer!r}, main_sha={self.main_sha!r}',
            )
        if self.failed_twice_on_main and self.answer is not MainProbeAnswer.PREEXISTING:
            raise ValueError(
                'a main probe verdict carries ids main failed twice only when it is preexisting: '
                f'answer={self.answer!r}, failed_twice_on_main={sorted(self.failed_twice_on_main)!r}',
            )
        if self.fails_only_alone and not self.failed_twice_on_main:
            raise ValueError(
                'a main probe verdict that fails_only_alone names those tests in failed_twice_on_main: '
                f'answer={self.answer!r}, main_sha={self.main_sha!r}',
            )

    @property
    def answered(self) -> bool:
        return self.answer is not MainProbeAnswer.DROPPED

    @property
    def is_preexisting(self) -> bool:
        return self.answer is MainProbeAnswer.PREEXISTING

    def as_pair(self) -> tuple[bool, str]:
        """The ``(is_preexisting, main_sha)`` contract: a dropped probe reads as not main's, fail-safe."""
        return self.is_preexisting, self.main_sha


class MainProbeDropped(Exception):
    """Raised inside the probe where it cannot answer; the probe's outer handler turns it into DROPPED."""
