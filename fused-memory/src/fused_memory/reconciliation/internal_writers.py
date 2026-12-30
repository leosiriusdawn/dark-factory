"""House-operated memory-writer registry (task 3138, PRD §9 leaf μ).

Answers exactly one question: **is this ``agent_id`` a recognised house
writer?**  Two consumers share the answer:

* ``flag_dedup.filter_style_only_authorship_flags`` — the deterministic gate
  that drops a possible-injection / fabricated-content flag whose cited
  entries turn out to have been written by our own agents.
* ``prompts/stage1.STAGE1_SYSTEM_PROMPT`` — which interpolates
  ``INTERNAL_WRITER_POPULATION_NOTE`` so the agent-facing policy states the
  population rather than hand-transcribing it (INV-5).

**Incident this closes.** In reify esc-5564-1, Stage 1 flagged its *own*
earlier consolidator output (agent_id ``recon-stage-memory_consolidator``) as
"possibly injected/fabricated" because the imperative writing style looked
foreign to it.  Writing style is not evidence of authorship; the stored
``agent_id`` is.  The heuristic that produced that flag is emergent LLM
behaviour with no committed anchor, so the fix has to author the guardrail on
both sides — a prompt policy up front and this registry-backed code gate as
the backstop.

**Why a registry of its own rather than reusing a near-neighbour.**  The
agent_id grammar itself lives once, in
``shared/agent_identity.py::AGENT_KIND_PREFIXES``: this module classifies by
``parse_agent_identity`` and decides only WHICH kinds count as house writers.
Three neighbouring questions get different answers from that same parse, and
each would be wrong here:

* ``shared/agent_identity.py::AgentIdentity.actor_class`` maps every
  *unrecognised* agent_id to ``ActorClass.HUMAN`` as its safe-open default, so
  ``claude-task-3138-architect`` and ``attacker-xyz`` share an actor class.
  It structurally cannot separate known-house from unknown — which is the
  entire gate.  The kind (``TASK_AGENT`` against ``OTHER``) can.
* ``stats_verifier._KNOWN_STAGE_AGENT_IDS`` covers only the canonical
  recon-stage ids, missing ``claude-task-*`` / ``orchestrator-task-*`` /
  ``claude-interactive``.
* ``standing_decision_writer.HUMAN_AUTHORED_KINDS`` is ``{INTERACTIVE}`` and
  *deliberately* excludes agent/stage kinds to preserve an under-suppression
  bias (PRD decision 10); widening it would silently change standing-decision
  authorization.

**Adding a kind here widens what the gate refuses to flag.**  Every kind must
therefore be a house-operated writer family — an agent_id space this
deployment itself mints.  A kind whose prefixes could be claimed by an outside
writer would let injected content clear the gate by naming itself accordingly.
``ORCHESTRATOR`` is in the set because the orchestrator mints memory writes as
``orchestrator-task-<id>``; that also admits the bare ``orchestrator``,
``harness*`` and ``steward*`` ids, all minted by this deployment.
``DETERMINISTIC`` (``orchestrator-deterministic*``) is left out, and the
population note names it as an exclusion.
"""

from __future__ import annotations

from typing import Any

from shared.agent_identity import AgentKind, describe_agent_kinds, parse_agent_identity

# The agent kinds whose writes count as house-operated.  Kinds rather than
# prefixes: each family is open-ended (the recon stages, per-task agents and
# orchestrator workers all mint ids with a variable suffix), and the prefixes
# each kind covers live once, in shared.agent_identity.AGENT_KIND_PREFIXES --
# both recon-stage spellings included.
INTERNAL_WRITER_KINDS: frozenset[AgentKind] = frozenset(
    {
        # Reconciliation stage writers — the esc-5564-1 population itself
        # (``recon-stage-memory_consolidator``, ``reconciliation-stage-1``, …).
        AgentKind.RECON_STAGE,
        # Orchestrator worker writes (``orchestrator-task-3138``, …).
        AgentKind.ORCHESTRATOR,
        # Orchestrator-dispatched per-task agents (``claude-task-3138-architect``, …).
        AgentKind.TASK_AGENT,
        # The documented interactive/operator agent id.
        AgentKind.INTERACTIVE,
    }
)


def is_internal_writer(agent_id: Any) -> bool:
    """True iff *agent_id* is a string naming a recognised house writer.

    Fail direction is **positive-recognition-only**: this predicate gates the
    DROP of a security-shaped flag, so anything not positively recognised —
    a foreign id, ``None``, ``''``, or a non-string — returns False and leaves
    the flag standing.  Unknown authorship is unknown, never internal.
    """
    return parse_agent_identity(agent_id).kind in INTERNAL_WRITER_KINDS


# Agent-facing rendering of the population above, rendered from the kind set
# and the shared prefix table so the Stage-1 prompt interpolates the registry
# instead of restating it — adding a kind can never leave the prompt stale
# (INV-5).  ``standing_decision_writer._ARM1_REMEDY`` renders the same way.
INTERNAL_WRITER_POPULATION_NOTE: str = describe_agent_kinds(INTERNAL_WRITER_KINDS)
