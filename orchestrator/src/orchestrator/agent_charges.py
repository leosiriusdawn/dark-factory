"""The one cost row of a remote attempt.

A workflow that gets an attempt's result writes its row itself, as it does for
a run on this machine, with the attempt's request id as the receipt. This
module writes only the row of an attempt whose workflow did not. An attempt
the retry loop discarded while its workflow lived leaves no row, exactly as a
discarded run on this machine does.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from shared.cli_result import AgentResult, classify_cap_kill
from shared.cost_store import CostStore

from orchestrator.agent_attempt_state import AttemptRecord, ChargeBasis
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_protocol import Completed

__all__ = ['AttemptCharges', 'ChargeNotRecorded']


class ChargeNotRecorded(Exception):
    """An attempt that spent something, or may have, has no cost row, so it must not be settled yet."""

    def __init__(self, record: AttemptRecord, why: str) -> None:
        super().__init__(f'attempt {record.ref.request_id} is not charged: {why}')


@dataclass(frozen=True)
class AttemptCharges:
    cost_store: Callable[[], CostStore | None]

    async def ensure(self, record: AttemptRecord, result: CollectedAttempt | None) -> None:
        """Have *record*'s attempt charged: by the row that is there, or by a new one from *result*.

        Without a provider result the row says that the cost is unknown.
        Raises ``ChargeNotRecorded`` when there is no row in the end.
        """
        if record.never_launched:
            return
        store = self.cost_store()
        if store is None:
            raise ChargeNotRecorded(record, 'this project has no cost store')
        try:
            if await store.attempt_is_charged(str(record.ref.request_id)):
                return
            if record.charge is not None:
                return await _save(store, record, record.charge, _provider_result(result))
        except Exception as error:
            raise ChargeNotRecorded(record, f'{type(error).__name__}: {error}') from error
        raise ChargeNotRecorded(record, 'the journal does not say whom to charge')


def _provider_result(result: CollectedAttempt | None) -> AgentResult | None:
    outcome = None if result is None else result.manifest.outcome
    return outcome.result if isinstance(outcome, Completed) else None


async def _save(store: CostStore, record: AttemptRecord, charge: ChargeBasis, result: AgentResult | None) -> None:
    spent = result or AgentResult(success=False, output='', session_id=record.session_id or '')
    # The configured ceilings are not journaled, so only the CLI's own word for one counts here.
    capped_reason = classify_cap_kill(spent, budget_usd=None, max_turns=None)
    ended_at = record.updated_at if record.sealed is None else record.sealed.at
    await store.save_invocation(
        run_id=charge.run_id, account_name=charge.account_name, model=charge.model, role=charge.role,
        billing_mode=charge.billing,
        task_id=record.identity.task_id, project_id=record.identity.project_id,
        cost_usd=spent.cost_usd, cost_known=result is not None, duration_ms=spent.duration_ms,
        input_tokens=spent.input_tokens, output_tokens=spent.output_tokens,
        cache_read_tokens=spent.cache_read_tokens, cache_create_tokens=spent.cache_create_tokens,
        capped=capped_reason is not None, capped_reason=capped_reason,
        model_id=spent.model_id, resumed=spent.resumed, session_id=spent.session_id,
        sysprompt_sha=spent.sysprompt_sha, resources=spent.cgroup_resources,
        started_at=(record.started_at or record.acquired_at).isoformat(), completed_at=ended_at.isoformat(),
        attempt_request_id=str(record.ref.request_id), invocation_id=record.ref.request_id.hex, returned=False,
    )
