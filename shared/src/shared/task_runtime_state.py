"""TaskRuntimeEntry / TaskRuntimeSnapshot — the shared-visible wire contract
for per-task runtime state.

PRD ``plans/dashboard-task-runtime-endpoint-prd.md`` task beta (Open-Q2).
This is the ONE machine-checked contract (INV-1 contracts-machine-checked)
shared by two independent consumers:

- ``escalation.server``'s ``get_task_runtime_state`` MCP tool (task beta,
  this task) projects ``orchestrator.task_runtime.TaskRuntimeState`` (task
  alpha, task 2634) into this model and serializes it over the wire.
- The dashboard join (task gamma) imports this SAME model to decode the
  wire payload — no structurally-mirrored second copy (INV-5
  no-lockstep-duplication). The dashboard cannot import ``orchestrator``
  directly, so this model lives in ``shared/`` rather than alongside the
  ``orchestrator.task_runtime`` dataclass it mirrors.

Honest-failure projection: ``orchestrator.task_runtime.TaskRuntimeState``
reports ``loops``/``attempts``/``phase``/``started`` as ``None`` (plus a
non-empty ``error``) on a per-task artifact READ FAILURE — never a
fabricated ``0`` (structured-facts-at-failure). ``TaskRuntimeEntry`` mirrors
this exactly: ``loops``/``attempts`` are nullable ints, ``phase`` and
``lane_state`` are ``Literal | None`` (machine-checked vocabularies, but
absence is a legal, distinct state from every member), and ``error`` is
carried through unmodified. Coercing ``None`` to ``0``/a fabricated phase
would violate the project's loud-over-silent-degradation norm; dropping the
task would silently lose the failure signal. On the success path,
``loops``/``attempts`` ARE non-negative ints and ``phase`` IS one of the
three enum members — honest-zero and read-failure stay distinguishable on
the wire.

The same honest-failure discipline extends to the ENVELOPE via
``TaskRuntimeSnapshot.offline_reason`` (task 3517). ``offline=True`` alone
cannot tell an operator whether the orchestrator is down or the dashboard
was too starved to ask — the two demand opposite responses, and collapsing
them is what made the 2026-07-30 event get misdiagnosed. ``offline_reason``
carries that discriminator without touching ``offline``'s meaning: it is
additive and defaulted, so an old server (which omits the key) decodes into
``None`` on a new consumer, and a new server's explicit ``null`` is ignored
by an old consumer. Nothing about ``offline`` changes.

Follows the ``shared/src/shared/deploy_state.py`` precedent: a pydantic
model living in ``shared/`` and imported directly by each consumer
(``from shared.task_runtime_state import ...``), deliberately NOT
re-exported via ``shared/__init__.py`` (outside the enumerated public-API
surface that ``__all__`` / ``test_public_api.py`` track).

Cross-package vocabulary coupling: ``phase``/``lane_state`` are
machine-checked ``Literal`` vocabularies here, but free-form ``str`` on the
``orchestrator.task_runtime.TaskRuntimeState`` source (today's
``_derive_phase``/``_LANE_STATE_MAP`` only ever emit values inside this
vocab, but that is not an enforced invariant). The producer
(the ``get_task_runtime_state`` tool in
``orchestrator/src/orchestrator/mcp/ops_tools.py::register_ops_tools``) is responsible for handling
a future out-of-vocab value gracefully — it degrades that one task to an
honest per-task error entry instead of letting the ``ValidationError``
fail the whole snapshot; see ``orchestrator/src/orchestrator/mcp/ops_tools.py::_project_task_runtime_entry``.
This model itself still raises on construction with an out-of-vocab value
(INV-1) — it does not silently widen the type to catch drift.

``TaskRuntimeEntry.queued_work`` (task 12593) mirrors
``orchestrator.task_runtime.TaskRuntimeState.queued_work``: what a start on
queued work is built on, the sealed holders of its files, and what it waits
on at merge entry. It is additive and defaulted, by ``offline_reason``'s
interop rule, so an old server decodes to ``None``. ``BuiltOnAttempt.state``
mirrors ``orchestrator/src/orchestrator/attempt_register.py::AttemptState``;
``orchestrator/tests/test_queued_work_view.py`` pins the two vocabularies
equal.
"""

from typing import Literal

from pydantic import BaseModel, Field

from shared.built_on_edge import EdgeKind

__all__ = [
    'BuiltOnAttempt',
    'QueuedWorkEntry',
    'TaskRuntimeEntry',
    'TaskRuntimeSnapshot',
]


class BuiltOnAttempt(BaseModel):
    """One edge: the attempt a task is built on, its kind and current state."""

    task_id: str
    attempt: int
    kind: EdgeKind
    state: Literal['working', 'sealed', 'ended']


class QueuedWorkEntry(BaseModel):
    """What a task is built on, who else sealed holds its files, and what it
    waits on at merge entry (empty when it is not waiting)."""

    built_on: tuple[BuiltOnAttempt, ...] = ()
    sealed_holders: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    merge_entry_wait: tuple[BuiltOnAttempt, ...] = ()


class TaskRuntimeEntry(BaseModel):
    """One task's runtime state, projected for the wire.

    Field-for-field mirror of ``orchestrator.task_runtime.TaskRuntimeState``
    (task alpha, task 2634), with machine-checked ``Literal`` vocabularies
    for ``phase``/``lane_state`` in place of alpha's free-form ``str``.
    """

    task_id: int
    has_worktree: bool
    loops: int | None
    attempts: int | None
    started: str | None
    lane: str | None
    phase: Literal['PLAN', 'EXECUTE', 'DONE'] | None
    lane_state: Literal['assigned', 'quarantined', 'released'] | None
    error: str | None = None
    queued_work: QueuedWorkEntry | None = None


class TaskRuntimeSnapshot(BaseModel):
    """The ``get_task_runtime_state`` tool's full response envelope.

    ``offline`` is always ``False`` as emitted by the server itself — the
    dashboard (task gamma) synthesizes ``True`` client-side when the
    escalation server is unreachable.

    ``offline_reason`` is the SAME species as ``offline``: always ``None`` as
    emitted by the server, synthesized client-side by the dashboard's
    ``dashboard.data.task_runtime.fetch_task_runtime`` alongside ``offline=True``. It
    names the FAULT DOMAIN of the failed probe (task 3517):

    - ``'deadline_exceeded'`` — the probe's own deadline fired
      (``DEFAULT_PER_CALL_TIMEOUT``). Under a starved dashboard event loop
      this is the DASHBOARD's fault, not the orchestrator's: the dashboard
      was too busy to ask, and the orchestrator may be perfectly healthy.
      That is exactly the 2026-07-30 incident, which was misdiagnosed as an
      orchestrator outage because this field did not exist.
    - ``'unreachable'`` — connect refused, HTTP error status, or a malformed
      payload. Here the orchestrator IS the fault domain and an operator's
      next action is to go look at it. (Malformed-payload deliberately
      shares this member: the fault domain and the operator's next action
      are identical; the finer detail survives in the probe's WARNING.)

    ``offline=True`` with ``offline_reason=None`` is OUT-OF-CONTRACT for a
    dashboard-synthesized snapshot. It remains constructible (a hand-built
    snapshot, or an older dashboard), and consumers must treat it as an
    honest "unknown" — never fabricate a diagnosis for it.
    """

    offline: bool = False
    offline_reason: Literal['unreachable', 'deadline_exceeded'] | None = None
    tasks: list[TaskRuntimeEntry] = Field(default_factory=list)
