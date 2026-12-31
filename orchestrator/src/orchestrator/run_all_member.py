"""One member of a project's run-all suite, run alone in a tree.

The project names the command (``merge_evidence.scan_member_command``); this
module runs it as the merge gate runs its test leg and reads what the member did.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify import LegAloneRun, LegVerdict, VerifyResult, run_leg_alone
from orchestrator.verify_event_channel import MemberOutcome
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import FALLBACK_PREFIX

__all__ = ['MemberAloneRun', 'run_member_alone']


@dataclass(frozen=True)
class MemberAloneRun:
    """What the member did and the run behind it; ``verify`` is None when nothing ran or the run raised."""

    outcome: MemberOutcome
    verify: VerifyResult | None


async def run_member_alone(tree: Path, config: OrchestratorConfig, member: str) -> MemberAloneRun:
    """Run only *member* of the project's run-all suite in *tree*, once, in the merge role.

    NO_VERDICT when the project configures no member command, the run gave no
    verdict (:func:`run_leg_alone`), or the member's record and the command's
    exit disagree. A cancellation propagates.
    """
    command = config.merge_evidence.member_command(member)
    if command is None:
        return MemberAloneRun(MemberOutcome.NO_VERDICT, None)
    suite = ModuleConfig(prefix=FALLBACK_PREFIX, test_command=command)
    run = await run_leg_alone(tree, config, suite, Leg.TEST)
    return MemberAloneRun(_outcome(run, member), run.verify)


def _outcome(run: LegAloneRun, member: str) -> MemberOutcome:
    channel = None if run.verify is None else run.verify.test_event_channel
    if run.verdict is LegVerdict.NO_VERDICT or channel is None:
        return MemberOutcome.NO_VERDICT
    outcome = channel.member_outcome(member)
    exit_agrees = (outcome is MemberOutcome.FAILED) == (run.verdict is LegVerdict.FAILED)
    return outcome if exit_agrees else MemberOutcome.NO_VERDICT
