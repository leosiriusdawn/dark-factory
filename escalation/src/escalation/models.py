"""Data model for escalations.

Consumer-per-level contract (invariant):
  L0  level=0  producer: agent           consumer: steward (interactive review)
  L1  level=1  producer: steward/workflow consumer: escalation-watcher-auto (automated triage)
  L2  level=2  producer: auto-watcher     consumer: human (direct, bypasses auto-watcher)

Escalations are born at L2 when their severity is in BORN_AT_L2_SEVERITIES.
The exception is an informational harness-sentinel notice, filed in-process at
level 2 with severity 'info': the deferral sweep's deferral_holder_lost,
orchestrator/src/orchestrator/deferral_notices.py::file_holder_notice.
All other escalations start at L0 (level=0) and are promoted by handlers.

L2 cluster fields (default-empty; L0/L1 are unaffected):
  members:    list of member L1 escalation ids forming this cluster
  member_folded_at:
              member id -> ISO time a fold appended it (`queue.add_members_to_l2`);
              members present at creation are absent and joined at `timestamp`
  root_cause: dedup key for pending-L2 lookup, matched on its CANONICAL form
              (`escalation.canonical.canonical_root_cause`; task 3998), so
              near-duplicates differing only in case/whitespace/punctuation fold.
              Stored and displayed VERBATIM — the canonical form is a
              compare-time value and is never persisted.
  options:    proposed resolution options (e.g. ['A: rollback', 'B: fix forward'])

Structured-evidence field (default-empty; task 2558):
  evidence:   list of EvidenceEntry {observation, measured_at, ref} raw
              OBSERVATIONS backing the escalation (not causal diagnoses)

Pause-detector trip facts (default None; task 4686):
  ewa_rate_trip / park_stop_trip:
              EwaRateTripFacts / ParkStopTripFacts carried by the escalation
              a non-halting pause detector files instead of halting; the EWA
              facts include the window's dominant CategoryShareFacts (task 4687)

Retry-cap trip facts (default None; task 6771):
  retry_cap_trip:
              RetryCapTripFacts of a `retry_cap_exhausted` record: the
              structured cause of the requeue that tripped the cap

Task-meta GC failure facts (default None; task 3159):
  task_meta_gc_failure:
              TaskMetaGcFailureFacts carried by the task-meta GC sweep's
              failed-pass-streak escalation

Human-gate payload (default None; task 6390):
  review_due: ReviewDueState of a `review_due` record, the trigger chain's
              human gate (PRD completion-driven-triggers C4)
  review_due_withheld:
              why a human gate filed `milestone_gate` instead (task 9458)

Cancel-with-children facts (default None; task 8142):
  cancel_children / children / superseded_by:
              child rows, the disposition map and the superseders, as the
              JSON shared/src/shared/cancel_dispositions.py serializes them

Incoming-framing amendments (default-empty; task 3997):
  amendments: append-only list of Amendment entries -- the framing
              (root_cause/summary/detail/options) a fold carried in, preserved
              instead of discarded.  NEVER overwrites the record's own fields
              above: the original human-facing framing stays immutable.
  amendments_truncated:
              count of oldest entries shed to the
              `escalation/src/escalation/amendments.py::MAX_AMENDMENTS` cap;
              a durable structured fact so the loss is assertable from the
              record rather than only by log-scrape.
  amendments_chars_elided:
              the BYTE-side counterpart: count of characters dropped by the
              per-field caps in `escalation/src/escalation/amendments.py`
              (`MAX_AMENDMENT_LINE_CHARS` / `MAX_AMENDMENT_DETAIL_CHARS` /
              `MAX_AMENDMENT_OPTIONS`).  An
              entry count alone bounds nothing when one field is unbounded free
              text, so the two counters together are what make the list's size
              envelope assertable from the record.
  APPEND-AND-TRIM POLICY:
  `escalation/src/escalation/amendments.py::append_amendment_capped`, the
  single home every writer of these three fields goes through.

Over-fold evidence (default-empty; task 3998):
  root_cause_variants:
              the DISTINCT PRE-CANONICAL root_cause spellings that have folded
              into this L2, the record's own spelling seeded first.
              Canonicalising the match makes more promotes fold BY DESIGN, so
              its failure mode is OVER-folding — distinct causes silently merged
              under one canonical key — and this set is that failure's only
              observable signature.  NOT derivable from `amendments`, which
              sheds its oldest at the cap and would therefore under-report
              precisely during the runaway the count exists to catch.
  root_cause_variants_truncated:
              count of oldest spellings shed to the
              `queue._MAX_ROOT_CAUSE_VARIANTS` cap.  The TRUE distinct count is
              `len(root_cause_variants) + root_cause_variants_truncated`, so the
              loss stays assertable from the record rather than only by
              log-scrape.
  SOLE WRITER: `queue.add_members_to_l2` (also the sole trimmer).

Dedupe-provenance bound (default-0; task 4885):
  dedupe_children_truncated:
              count of oldest NON-HEAD child ids shed to the
              `queue._MAX_DEDUPE_CHILDREN` cap.  The TRUE provenance total is
              `len(dedupe_children) + dedupe_children_truncated`, so the loss
              stays assertable from the record rather than only by log-scrape.
              `dedupe_count` is the load-bearing RECURRENCE SIGNAL and is NOT
              capped — `dedupe_children` is provenance only, and the cap
              deliberately separates the two.
  SOLE WRITER: `queue.attach_dedupe_child` (also the sole trimmer).

Filing-identity field (default-None; task 3533, populated by task 3550):
  filing_claimant_run_id:
              the FILING incarnation's claimant id in
              `shared.task_claimant.compose_claimant_run_id` format;
              None = unknown.  STAMPED BY: `orchestrator.workflow.TaskWorkflow`,
              `orchestrator.harness.Harness`, and the
              `escalate_blocker`/`escalate_info` chokepoint in
              `escalation.server`.  For the producers that do NOT stamp it —
              and why each one's records are (or are not) moot — see the
              inventory on `escalation.pins.classify_pins`; do not restate or
              summarise it here, and in particular do not assume the
              non-stamping set is level-1/2-only.  Semantics and the fail-safe rule are stated
              once on `escalation.pins.classify_pins` (normative source:
              spec docs/task-escalation-state-spec.md S6) — do not restate
              them here.

Declared-dependency marker (default-empty; task 4377):
  pin_declared_by:
              WHAT outside the escalation store relies on this record
              staying OPEN — a deviation notice, an operator gate
              (e.g. 'task-3546-second-deviation-notice') — NOT who stamped
              it.  A non-empty list is the marker.
  pin_declared_reason:
              free-text WHY.  Not itself a marker: a reason with no
              declarer blocks nothing.

  WHY THIS EXISTS.  An OPEN escalation record is a PRESERVATION MECHANISM
  for its subject task: `orchestrator/task_ground_truth.py::_RECOVERY` has
  no row for the pinned shape (IN_PROGRESS, no live claimant, exists
  off-main, has_open_escalation=True), so it falls through to
  `RecoveryAction.LEAVE` and the row survives.  CLOSING the record flips
  that boolean and the same shape recovers to REVERT_TO_PENDING — so a
  close is a state-changing act on the subject task even under
  `action='close_only'`, and even a `resume`/`restart`/`abandon` spends
  the preservation just as completely.  Before this marker nothing at
  resolve time could tell that a record was deliberately relied upon: on
  2026-08-08 an L2 cascade close of the homogeneous 11-member cluster
  esc-3237-5 dismissed esc-3371-2, the only pin preserving mu-gate
  validation specimen task 3371, and the specimen is permanently gone.

  NOT `escalation.pins.classify_pins`.  That module answers "does this
  ALREADY-OPEN record veto recovery?" from an automatic severity/level
  policy — classification AT RECOVERY TIME, and it protects nothing from
  being CLOSED.  This marker is protection AT RESOLUTION TIME, driven by
  an explicit declaration; the two are deliberately separate seams.

  WRITERS: a filer may construct a record already declared
  (`orchestrator/src/orchestrator/deterministic_runner.py::curator_gate_pin`,
  task 3346); after filing, `queue.declare_pin` is the only writer.
  Enforcement: `escalation/declared_pins.py::blocking_pin_declarations`
  consulted by `escalation/server.py::resolve_issue`.

Unidentified acts (default-empty; task 15754):
  unidentified_acts:
              append-only list of UnidentifiedAct, one per successful
              authority-bearing call on this record by a caller that sent no
              identity header.  Unlike `resolved_via`, no later write replaces
              an entry.
  SOLE WRITER: `queue.record_unidentified_act`.
"""

from __future__ import annotations

import contextlib
import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    NotRequired,
    Protocol,
    TypedDict,
    TypeGuard,
    TypeVar,
)

from shared import escalation_layout

from escalation.categories import EscalationCategory

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from shared.task_metadata import TriggerChainSkill

logger = logging.getLogger(__name__)


class TrainState(TypedDict):
    """Per-train context embedded in L1/L2 escalations for park-prefix derail triage.

    Shape mirrors the dict returned by TaskWorkflow._build_train_state (PRD § 9.8).
    TypedDict at runtime is a plain dict; existing from_dict / to_dict / asdict()
    paths are unaffected — round-trip fidelity is unchanged.
    """

    id: str               # train identifier
    order: int            # this task's position in the train (0-based)
    parked_members: list[str]  # sibling task_ids at merge-deferred, excluding self
    failing_member: str   # this task's id (the one that triggered BLOCKED)


SidecarOnMain = Literal['declares', 'does_not_declare', 'unverified']


class CheckSidecarSite(TypedDict):
    """The owner's capability-manifest sidecar, as read at main when the escalation was filed."""

    path: str  # shared.capability_manifest.sidecar_for(owner's metadata.prd_path, project root), repo-relative
    on_main: SidecarOnMain


class DeliveredCheckOwner(TypedDict):
    """Who declares a failing delivered check, and where (`dependency_capability`, task 7514).

    `task_id` is the DEPENDENCY whose metadata.delivered_checks carries `check_name`;
    the record's own task_id is the blocked dependent, which is only ever re-pended.
    `sidecar` is None when the owner's prd_path names no sidecar under the project root.
    """

    task_id: str
    check_name: str
    sidecar: CheckSidecarSite | None


class VerifyFailure(TypedDict):
    """A failing verify's sha-independent identity, stamped by the orchestrator so no consumer parses detail prose for it.

    It is the pair `orchestrator/src/orchestrator/main_health_fix_owner.py::MainBreak.signature` keys on.
    """

    category: str
    cause_hint: str


class MainFixTaskRefusal(StrEnum):
    """Why the `ensure_main_fix_task` escalation tool answered `ensured: false`."""

    NO_ORCHESTRATOR = 'no_orchestrator'
    """The escalation server runs standalone, with no orchestrator to file through."""
    UNKNOWN_ESCALATION = 'unknown_escalation'
    """No escalation record has the given id."""
    NO_VERIFY_FAILURE = 'no_verify_failure'
    """The record carries no usable `verify_failure`, so the break has no signature to own."""
    NO_TASK_STORE = 'no_task_store'
    """The orchestrator has no fix-main task filer (no merge worker)."""
    NOT_ENSURED = 'not_ensured'
    """The filer could neither adopt nor file an owner (task store lookup or submit failed)."""

    def answer(self, detail: str) -> dict[str, Any]:
        """The tool's refusal answer, for the server and the orchestrator alike; `main_fix_task_ensured_answer` is its success."""
        return {'ensured': False, 'reason': self.value, 'detail': detail}


def main_fix_task_ensured_answer(task_id: str, *, filed: bool, signature: str) -> dict[str, Any]:
    """The `ensure_main_fix_task` tool's success answer; `MainFixTaskRefusal.answer` is its refusal.

    *filed* is False when the break's open owner was adopted.  Plain dicts,
    not TypedDicts, because every escalation-server tool answers
    `dict[str, Any]`.
    """
    return {'ensured': True, 'task_id': task_id, 'filed': filed, 'signature': signature}


class IndexHealthState(TypedDict):
    """FalkorDB index-provisioning drift context for `recon_missing_index` (task 3709).

    Shape mirrors the record produced by
    fused_memory.reconciliation.index_health.summarize_index_health(), projected
    by the drift detector (PRD δ, D8 + D11).

    The drifted graph and the missing specs are carried as FIRST-CLASS FIELDS so
    no consumer parses `summary`/`detail` prose to recover a fact the emitter
    already had in a variable (INV-2).

    Index specs are stored as JSON LISTS, never tuples: a tuple deserialises
    back as a list, so storing tuples would make the on-disk record fail to
    round-trip identically and break equality for any payload comparison.

    TypedDict at runtime is a plain dict; existing from_dict / to_dict /
    asdict() paths are unaffected — round-trip fidelity is unchanged.
    """

    group_id: str                  # the graph whose index state drifted
    missing: list[list[str]]       # expected-but-absent specs, sorted
    unexpected: list[list[str]]    # present-but-unexpected specs (reported, never acted on)
    expected_total: int            # size of the expected set this was diffed against


class ReviewDueState(TypedDict):
    """The human gate of a trigger chain, as filed (PRD
    plans/completion-driven-triggers-prd.md C4).

    `skill` is the BARE skill name; renderers add the slash. `launched_from`
    is this record's own id. `verdict` is the completion gate's
    predicate_verdict, None in the interim form or when the read failed.
    """

    skill: TriggerChainSkill
    project_id: str
    project_root: str
    run_id: str
    human_gate_task_id: str
    completion_gate_task_id: str | None
    verdict: dict[str, object] | None
    fired_at: str
    launched_from: str


class CauseShareFacts(TypedDict):
    """One structured sub-cause's count within its category."""

    cause: str
    count: int


class CategoryShareFacts(TypedDict):
    """One escalation category's share of a digest window's escalations, with its
    top sub-cause; the EWA trip's storm annotation."""

    category: str
    count: int
    total: int
    top_cause: CauseShareFacts | None


class EwaRateTripFacts(TypedDict):
    """The EWA submission-rate detector's facts at the moment it tripped.

    Carried as FIRST-CLASS FIELDS so no consumer scrapes prose for a fact the
    detector already had in a variable (INV-2;
    plans/scheduler-pause-halt-retirement-prd.md §6 invariant 5).

    TypedDict at runtime is a plain dict; existing from_dict / to_dict /
    asdict() paths are unaffected — round-trip fidelity is unchanged.
    """

    ewa: float                 # the EWA of submissions per done that tripped
    threshold: float           # the configured trip threshold
    ratio: float               # this step's submissions / max(dones, 1)
    window_secs: float         # the digest window the ratio was measured over
    dones_in_window: int       # tasks that reached done in that window
    submissions_in_step: int   # tasks submitted in that step
    dominant_category: CategoryShareFacts | None  # the window's most frequent category, or None for an empty window


class ParkStopTripFacts(TypedDict):
    """The park-stop detector's facts at the moment it tripped.

    Carried as FIRST-CLASS FIELDS so no consumer scrapes prose for a fact the
    detector already had in a variable (INV-2;
    plans/scheduler-pause-halt-retirement-prd.md §6 invariant 5).

    TypedDict at runtime is a plain dict; existing from_dict / to_dict /
    asdict() paths are unaffected — round-trip fidelity is unchanged.
    """

    blocked_in_window: int     # tasks that transitioned to blocked in the window
    window_secs: float         # the sliding window those transitions were counted in
    threshold: int             # the configured trip threshold


class RetryCapTripFacts(TypedDict):
    """The retry cap's facts at the moment a task exhausted it.

    Carried as FIRST-CLASS FIELDS so no consumer scrapes the summary prose for
    the requeue cause the scheduler already had in a variable (INV-2).

    TypedDict at runtime is a plain dict; existing from_dict / to_dict /
    asdict() paths are unaffected — round-trip fidelity is unchanged.
    """

    requeue_cause: str         # orchestrator RequeueCause value of the requeue that tripped the cap
    cap: int                   # the ceiling that fired
    requeue_count: int         # every requeue the caps counted, plus the non-counting ones since the last restart


TaskMetaGcFailureKind = Literal['list', 'status_read', 'remove']


class TaskMetaGcFailedPath(TypedDict):
    """One path the task-meta GC sweep could not list, read status for, or remove.

    INV-2's first-class carrier for a single failure of
    orchestrator/src/orchestrator/task_meta_gc.py::TaskMetaGc.
    """

    kind: TaskMetaGcFailureKind
    path: str                  # the path the failure is about
    errno: int | None          # the OSError errno; None for a status-read error
    reason: str                # the error's own message


class TaskMetaGcFailureFacts(TypedDict):
    """The task-meta GC sweep's facts when its failed-pass streak escalates.

    INV-2's first-class carrier for
    orchestrator/src/orchestrator/task_meta_gc.py::TaskMetaGc. ``failed`` is
    capped; ``failed_total`` is the full count of the pass's failures.
    """

    reclaimed: int                  # task roots the failing pass still removed
    consecutive_failed_passes: int  # the streak that reached the threshold
    threshold: int                  # the configured failure_streak_threshold
    failed_total: int               # every failure in the pass
    failed: list[TaskMetaGcFailedPath]


class EvidenceEntry(TypedDict):
    """A single structured raw-OBSERVATION backing an escalation (task 2558).

    Each entry records what was measured, when, and against which ref — NOT a
    causal diagnosis.  Filers put observations here (and in summary/detail) and
    put any causal claim in the record's ``hypothesis`` field, so a reviewer
    never reads an unverified guess as fact (survey §1.7 precedent: a
    "last-green" rewind recommendation named a commit that ALSO failed).

    Shape mirrors the TrainState TypedDict.  TypedDict at runtime is a plain
    dict; existing from_dict / to_dict / asdict() paths are unaffected —
    round-trip fidelity is unchanged.  ``Escalation.__post_init__`` checks the
    shape: each entry must carry str ``observation``, ``measured_at`` and
    ``ref``, else construction raises UnknownEscalationValue.  Extra keys are
    kept untouched.
    """

    observation: str   # what was measured, e.g. "main red at abc123 (exit 134)"
    measured_at: str   # when/where measured, e.g. "HEAD=abc123 @ 2026-07-14T00:00:00+00:00"
    ref: str           # ref/context this was measured against, e.g. "rerun#2" or "HEAD=abc123"


class UnidentifiedAct(TypedDict):
    """One successful authority-bearing act by a caller that sent no identity header (task 15754).

    ``tool`` and ``action`` are the call as
    ``escalation/src/escalation/authority.py::AUTHORITY_BEARING`` names it.
    ``level`` is the record's level when the call was made. ``at`` is the UTC
    ISO time the queue stamped. ``Escalation.__post_init__`` checks the shape.
    """

    tool: str
    action: str | None
    level: int | None
    at: str


class Amendment(TypedDict):
    """Framing a fold carried IN, appended rather than discarded (task 3997).

    When `promote_to_l2` folds a new promote into an existing pending L2, the
    incoming root_cause/evidence/options/summary used to be dropped on the floor
    (measured: 336,875 characters lost).  Each such fold now appends one of these
    to `Escalation.amendments`.  An explicit `queue.EscalationQueue.amend`
    (task 4886) appends one too, with no fold behind it; the two sources are
    distinguishable by `agent_role`.  The record's OWN framing is never
    overwritten — both the original and every incoming reframing survive, which
    is the point.

    `detail` holds `promote_to_l2`'s ``evidence`` ARGUMENT — the same argument the
    create path writes into the record's own `detail` — so a reader can diff an
    amendment against the record like-for-like.  It is deliberately NOT called
    `evidence`: `Escalation.evidence` is the semantically different structured
    EvidenceEntry list (task 2558), and two different things called `evidence` on
    one record would be a legibility trap.

    `root_cause` is the PRE-canonical incoming value, which is what makes an
    over-folding root-cause canonicaliser detectable after the fact.

    `timestamp` is stamped by the queue at write time, never author-supplied —
    the write chokepoint owns its clock (mirroring `stamp_triage`/`triaged_at`),
    so a caller cannot backdate an amendment.

    Every free-text field is stored ELIDED to the amendments module's per-field
    caps, with an in-band marker naming what was dropped
    (`escalation/src/escalation/amendments.py::_build_amendment`), and
    `options` is capped in length.  A field ending in that marker is the HEAD of
    what was submitted, not all of it; the record-level `amendments_chars_elided`
    holds the running character total.

    Shape mirrors the EvidenceEntry / TrainState TypedDicts.  TypedDict at
    runtime is a plain dict; existing from_dict / to_dict / asdict() paths are
    unaffected — round-trip fidelity is unchanged.  Stored verbatim with no
    shape validation, so a partial entry is accepted rather than rejected.
    """

    timestamp: str        # ISO, stamped by queue.add_members_to_l2 at write time
    agent_role: str       # the session that submitted this framing
    root_cause: str       # the PRE-canonical incoming root cause
    summary: str          # incoming one-line hypothesis
    detail: str           # incoming `evidence` argument (see docstring on the name)
    options: list[str]    # incoming proposed resolution options


class LateResolution(TypedDict):
    """A substantive resolution that arrived AFTER an automated sweep had already
    dismissed the record — captured rather than dropped on the floor (task 4495).

    THE RACE.  The W9-δ steward auto-dismiss (`orchestrator.steward` ->
    `_dismiss_capped_l0`) closes a capped L0 with `resolved_by='auto-dismissed'`.
    A `resolve_issue` call already in flight from the killed agent session can
    land microseconds later, on a record that is now terminal.  `queue.resolve()`
    correctly refuses to re-close it (its status check is an atomic check-and-set
    inside `escalation_id_lock`) — but it used to also DISCARD the incoming text,
    so the steward's actual finding was destroyed and the record kept the
    `resolution_class='benign'` the automated dismissal derived (esc-3902-1).

    Each such late arrival now appends one of these instead.  The record's OWN
    terminal state — `status` / `resolution` / `resolved_at` / `resolved_by` — is
    NEVER overwritten: by the time the late call arrives, downstream waiters have
    already consumed that state and the workflow has resumed, so flipping it
    would rewrite history that was already acted on.  Append-only preservation
    mirrors the `Amendment` precedent above exactly.

    `timestamp` is stamped by the queue at write time, never author-supplied —
    the write chokepoint owns its clock (mirroring `Amendment` / `stamp_triage`)
    so a caller cannot backdate a capture.

    `prior_resolution_class` records the stamp this capture SUPERSEDED (the
    derived `'benign'`), so the correction `queue.resolve()` may apply destroys
    nothing and the original derivation stays auditable.  None when no
    correction was made.

    `resolution` is stored ELIDED to the per-entry cap with an in-band marker
    naming what was dropped (`amendments.py::build_late_resolution`); a field
    ending in that marker is the HEAD of what was submitted, not all of it, and
    the record-level `late_resolutions_chars_elided` holds the running total.

    `dismiss` is the only fact recorded about what the late caller WANTED, and
    deliberately so: the finer C1 action (`resume` / `restart` / `park` / ...)
    is not a `queue.resolve()` argument at all — `server.resolve_issue` stamps
    it onto the record BEFORE calling, a path an already-terminal record never
    takes — so a key for it could only ever hold None.  A field that structurally
    cannot be populated states a fact the entry does not hold; the coarse
    dismiss/resolve intent that `resolve()` genuinely receives is kept instead.

    `ruled_by_human` is the late caller's assertion that a human ruled, kept
    here because the record's own flag is terminal state and is not moved.
    Entries captured before the key existed lack it.

    Shape mirrors the Amendment / EvidenceEntry / TrainState TypedDicts.
    TypedDict at runtime is a plain dict; existing from_dict / to_dict /
    asdict() paths are unaffected — round-trip fidelity is unchanged.  Stored
    verbatim with no shape validation, so a partial entry is accepted rather
    than rejected.
    """

    timestamp: str                        # ISO, stamped by queue.resolve() at write time
    resolution: str                       # the incoming free text that would have been lost
    resolved_by: str | None               # the incoming resolver attribution
    dismiss: bool                         # whether the incoming call asked to dismiss
    prior_resolution_class: str | None    # the stamp this capture superseded, or None
    ruled_by_human: NotRequired[bool | None]  # the incoming human-ruling assertion


# The instruction `escalate_blocker` appends to its response, telling the FILER
# what to do next.  NO CODE READS IT — the only consumer is the agent reading
# the tool result — so the string itself is the whole contract: it is quoted
# verbatim, as plain prose, by `orchestrator.agents.roles.ESCALATION_LADDER_CORE`
# (role prompts cannot be f-strings) and by `escalate_blocker`'s tool docstring.
# A rename would therefore silently decouple the instruction from the response
# it describes, raising no import error anywhere; these names exist so the
# prompt's copy can be pinned against the emission site from across the package
# boundary (orchestrator/tests/test_roles_escalation_ladder.py).
#
# NOT `ResolveAction` below, the handler-side `resolve_issue` disposition
# (resume/restart/park/abandon/close_only).  That is an orthogonal
# vocabulary which merely shares a key name; the two must not be merged.
ACTION_TERMINATE_CLEANLY: str = 'terminate_cleanly'   # persistence was observed
ACTION_KEEP_DRIVING: str = 'keep_driving'             # persistence is unconfirmed
FILER_ACTIONS: tuple[str, ...] = (ACTION_TERMINATE_CLEANLY, ACTION_KEEP_DRIVING)


# The `status` a filing carries when the write was ACCEPTED but a post-write
# re-read could not confirm it landed, and the `persist_check` verdict that
# says why.  Emitted by `escalation.queue.observed_submit_response`.
#
# Unlike FILER_ACTIONS above, CODE reads this status, and across a module
# boundary: `escalate_blocker` compares it to choose which action to append.
# So a rename at the emission site would leave the comparison matching nothing
# and hand an agent `terminate_cleanly` on a filing that never landed — the
# exact defect the status exists to prevent — while raising no import error
# anywhere.  Naming it is what makes the emit and the compare the same object.
STATUS_ACCEPTED_UNPERSISTED: str = 'accepted_unpersisted'

# `absent`: nothing for that id is on disk at all.  `unreadable`: a read was
# attempted and failed, or a file IS on disk that yields no record (a torn or
# corrupt write) — either way the record's state is unknown rather than known
# to be missing.  The distinction is for the operator debugging the outage; it
# never changes what the filer should do.
PERSIST_CHECK_ABSENT: str = 'absent'
PERSIST_CHECK_UNREADABLE: str = 'unreadable'
PERSIST_CHECKS: tuple[str, ...] = (PERSIST_CHECK_ABSENT, PERSIST_CHECK_UNREADABLE)


# The closed vocabularies of an escalation record (S2 PRD C1).  Every set and
# rank below is derived from these enums, never kept by hand beside them, and
# parse_status / parse_severity / parse_action are the one parse every check
# (construction, use site, write boundary) goes through.
class EscalationStatus(StrEnum):
    """An escalation record's lifecycle status."""

    PENDING = 'pending'
    RESOLVED = escalation_layout.RESOLVED
    DISMISSED = escalation_layout.DISMISSED


OPEN_STATUSES: frozenset[EscalationStatus] = frozenset({EscalationStatus.PENDING})
TERMINAL_STATUSES: frozenset[EscalationStatus] = frozenset(
    {EscalationStatus.RESOLVED, EscalationStatus.DISMISSED}
)


class Severity(StrEnum):
    """An escalation's severity, declared in ascending urgency (SEVERITY_RANK's order)."""

    INFO = 'info'
    BLOCKING = 'blocking'
    CRITICAL = 'critical'
    URGENT = 'urgent'


class ResolveAction(StrEnum):
    """The handler-side `resolve_issue` disposition of a resolved escalation."""

    RESUME = 'resume'
    RESTART = 'restart'
    PARK = 'park'
    ABANDON = 'abandon'
    CLOSE_ONLY = 'close_only'


class FilingSite(StrEnum):
    """The filing site a reader discriminates a record on, declared by its filer (S2 PRD C4)."""

    SCOPE_DIVERGENCE = 'scope_divergence'
    DONE_STEP_COMMIT_ORPHAN = 'done_step_commit_orphan'


_E = TypeVar('_E', bound=StrEnum)


class _Absent:
    """The type of ABSENT; one instance, compared by identity."""

    __slots__ = ()

    def __repr__(self) -> str:
        return '<absent>'


#: UnknownEscalationValue.value for a required key that is missing outright,
#: distinct from any value the key could hold (a literal '<absent>' included).
ABSENT = _Absent()


class UnknownEscalationValue(ValueError):
    """A closed escalation field holds a value outside its vocabulary, or an
    evidence entry has the wrong shape.

    *field* names the field (or the evidence path, e.g. ``evidence[1].ref``),
    *value* is the raw value found (``ABSENT`` for a missing key), and
    *record_id* the record's id when known.  A vocabulary failure carries the
    accepted values in *legal*; a shape failure carries an empty *legal* and
    describes the expected shape in *expected* instead.  The attributes hold
    the raw values; the message caps the record id and the value's repr,
    because both come from the file being read and readers (the dashboard's
    issue details) quote the message as a bounded string.
    """

    def __init__(
        self, field: str, value: object, legal: tuple[str, ...], record_id: str | None,
        *, expected: str | None = None,
    ) -> None:
        self.field = field
        self.value = value
        self.legal = legal
        self.expected = expected
        self.record_id = record_id
        shown_id = _capped(str(record_id)) if record_id is not None else '<unknown id>'
        found = f'escalation {shown_id}: {field}={_capped(repr(value))}'
        if expected is not None:
            super().__init__(f'{found}: expected {expected}')
        else:
            super().__init__(f'{found} is not one of {", ".join(legal)}')


_MESSAGE_VALUE_CAP = 120


def _capped(text: str) -> str:
    return text if len(text) <= _MESSAGE_VALUE_CAP else f'{text[:_MESSAGE_VALUE_CAP]}…'


def _parse(enum: type[_E], field_name: str, raw: object, record_id: str | None) -> _E:
    try:
        return enum(raw)
    except (ValueError, TypeError):
        raise UnknownEscalationValue(
            field_name, raw, tuple(member.value for member in enum), record_id,
        ) from None


def parse_status(raw: object, *, record_id: str | None = None) -> EscalationStatus:
    """*raw* as an EscalationStatus member, else UnknownEscalationValue."""
    return _parse(EscalationStatus, 'status', raw, record_id)


def parse_severity(raw: object, *, record_id: str | None = None) -> Severity:
    """*raw* as a Severity member, else UnknownEscalationValue."""
    return _parse(Severity, 'severity', raw, record_id)


def parse_action(raw: object, *, record_id: str | None = None) -> ResolveAction:
    """*raw* as a ResolveAction member, else UnknownEscalationValue."""
    return _parse(ResolveAction, 'resolution_action', raw, record_id)


def parse_filing_site(raw: object, *, record_id: str | None = None) -> FilingSite:
    """*raw* as a FilingSite member, else UnknownEscalationValue."""
    return _parse(FilingSite, 'filing_site', raw, record_id)


def parse_original_severity(raw: object, *, record_id: str | None = None) -> Severity:
    """*raw* as a Severity member, else UnknownEscalationValue naming original_severity."""
    return _parse(Severity, 'original_severity', raw, record_id)


# Severities that cause an escalation to be created directly at L2,
# bypassing the auto-watcher and routing straight to a human.
BORN_AT_L2_SEVERITIES: frozenset[Severity] = frozenset({Severity.CRITICAL, Severity.URGENT})

# The harness sentinel role namespace: only a role in it may file at a
# BORN_AT_L2_SEVERITIES severity (resolves PRD Open question 2, C4/D3).
#   harness-*      → harness-stranded-blocked-reaper, harness-reconcile,
#                    harness-orphan-reaper (harness.py)
#   orchestrator-* → orchestrator-scheduler, orchestrator-watcher-supervisor
#                    (the watcher-outage L2 named in the user-observable signal)
# Verified against orchestrator/src/orchestrator/agents/roles.py: NO LLM agent
# role (architect, implementer, debugger, merger, steward, deep_reviewer,
# reviewer_comprehensive, judge, simple_task) uses either prefix.
# A prefix check is forward-compatible: new harness sentinels are auto-exempt.
HARNESS_SENTINEL_ROLE_PREFIXES: tuple[str, ...] = ('harness-', 'orchestrator-')


def is_harness_sentinel_role(agent_role: str | None) -> bool:
    """True when *agent_role* is in the harness sentinel role namespace.

    ``(agent_role or '')`` makes ``None`` or ``''`` (possible on legacy or
    deserialized records) answer False rather than raise ``AttributeError``.
    """
    return (agent_role or '').startswith(HARNESS_SENTINEL_ROLE_PREFIXES)

# The supervised escalation watcher's wire contract (PRD
# plans/review-all-s3-escalation-server-and-queue-boundary-prd.md, C6): the
# connection-capability header names the harness sends and the server reads,
# and the identity the watcher connects as.  Every client and the server read
# these constants, so a rename cannot split them.  parse_caller_identity below
# is the one parse of the headers off a request (S2 PRD ε, C6).
LEVELS_HEADER: str = 'X-Escalation-Levels'
IDENTITY_HEADER: str = 'X-Escalation-Identity'
WATCHER_AUTO_IDENTITY: str = 'orchestrator-escalation-watcher-auto'


class CallerChannel(StrEnum):
    """How a call reached the escalation server (S2 PRD ε, C6).

    IDENTIFIED: an HTTP request carrying an identity header. UNIDENTIFIED: an
    HTTP request without one. IN_PROCESS: no request at all (``tool.fn()``,
    stdio, an in-process filer).
    """

    IDENTIFIED = 'identified'
    UNIDENTIFIED = 'unidentified'
    IN_PROCESS = 'in_process'


@dataclass(frozen=True)
class CallerIdentity:
    """One call's parsed capability headers and the channel it arrived on.

    *identity* is the asserted identity header (None when absent or blank).
    *levels* is the levels restriction, None when no levels header was sent.
    The ceiling the two give together is ``authority.effective_levels``.
    """

    identity: str | None
    levels: frozenset[int] | None
    channel: CallerChannel


class BadCapabilityHeader(ValueError):
    """A capability header is present but unparseable; every reading tool refuses it."""

    code: ClassVar[str] = 'bad_capability_header'

    def __init__(self, header: str, value: str) -> None:
        self.header = header
        self.value = value
        super().__init__(
            f'unparseable {header} header {value!r}; '
            'expected comma-separated non-negative ints'
        )


def _asserted_identity(headers: Mapping[str, str]) -> str | None:
    """The one identity-header rule: absent, empty or blank is no identity."""
    # fastmcp's get_http_headers lower-cases header names.
    raw = headers.get(IDENTITY_HEADER.lower())
    if raw is None or not raw.strip():
        return None
    return raw


def _asserted_levels(headers: Mapping[str, str]) -> frozenset[int] | None:
    """The levels header as a set of ints, None when absent.

    Whitespace around each token is tolerated (``"0, 1"``). Fail-closed: an
    empty value, an empty token (``"0,,1"``) or a token that is not a
    non-negative integer (``"-1"``, ``"1.0"``) raises BadCapabilityHeader, so a
    malformed restriction is never read as no restriction.
    """
    raw = headers.get(LEVELS_HEADER.lower())
    if raw is None:
        return None
    tokens = [token.strip() for token in raw.split(',')]
    if any(not token or not token.isdigit() for token in tokens):
        raise BadCapabilityHeader(LEVELS_HEADER, raw)
    return frozenset(int(token) for token in tokens)


def caller_channel(headers: Mapping[str, str], *, in_request: bool) -> CallerChannel:
    """The channel of a call; never raises, so a filing is never refused for a header."""
    if not in_request:
        return CallerChannel.IN_PROCESS
    if _asserted_identity(headers) is None:
        return CallerChannel.UNIDENTIFIED
    return CallerChannel.IDENTIFIED


def parse_caller_identity(headers: Mapping[str, str], *, in_request: bool) -> CallerIdentity:
    """The one parse of a call's capability headers; raises BadCapabilityHeader."""
    return CallerIdentity(
        identity=_asserted_identity(headers),
        levels=_asserted_levels(headers),
        channel=caller_channel(headers, in_request=in_request),
    )


def parse_caller_channel(raw: object, *, field_name: str, record_id: str | None = None) -> CallerChannel:
    """*raw* as a CallerChannel member, else UnknownEscalationValue naming *field_name*."""
    return _parse(CallerChannel, field_name, raw, record_id)

# All valid severity values accepted by the MCP tools (escalate_blocker /
# escalate_info).  Used to validate caller input and return a clear error
# rather than silently misrouting escalations.  Plain str values, not members,
# so a sorted() render in a tool refusal shows the bare words.
KNOWN_SEVERITIES: frozenset[str] = frozenset(severity.value for severity in Severity)


def normalised_severity(severity: str | None) -> str:
    """The form every severity classifier compares against KNOWN_SEVERITIES.

    Case- and whitespace-insensitive, for caller input; a null reads as ``''``.
    """
    return str(severity or '').strip().lower()

# Urgency ordering over KNOWN_SEVERITIES, used by every severity FOLD in the
# system (dedupe-child promotion, L2 member inheritance, the L2 update-path
# floor).  Alphabetical comparison is wrong ('blocking' < 'info'), so the rank
# is explicit: derived from Severity's declaration order, so it is total over
# the vocabulary by construction.  The BORN_AT_L2 severities (critical/urgent)
# outrank 'blocking', which is what lets a born-at-L2 child promote a
# lower-severity parent.
#
# The ordering mirrors the repo's only other canonical escalation-severity
# ranking — cockpit/src/cockpit/priority.py's _ESCALATION_SEVERITIES and its
# severity_weights (urgent 6.0 > critical 5.0 > blocking 2.5 > info 0.25) — so
# the two are traceably one decision rather than two guesses that can drift.
# Keyed by Severity members; annotated over str (PRD D2) so a caller holding a
# plain severity string looks it up type-clean, as a member hashes equal to it.
SEVERITY_RANK: dict[str, int] = {severity: rank for rank, severity in enumerate(Severity)}


def max_severity(a: str, b: str) -> str:
    """Return the higher-urgency severity string between *a* and *b*.

    Fail-soft on unknown input: an unrecognised severity is WARNed about and
    treated as rank 0 (info-level) rather than raising, so malformed input can
    never crash a fold nor cause an unexpected upward promotion.  The ``>=``
    tie-break on *a* makes equal-rank comparisons — including unknown-vs-unknown
    — deterministic rather than arbitrary.
    """
    for val in (a, b):
        if val not in SEVERITY_RANK:
            logger.warning(
                'max_severity: unrecognised severity %r — treating as info-level '
                '(rank 0). Known values: %s',
                val,
                ', '.join(SEVERITY_RANK),
            )
    return a if SEVERITY_RANK.get(a, 0) >= SEVERITY_RANK.get(b, 0) else b

# Ladder levels an AGENT-side MCP filing (escalate_blocker) may be born at.
# 0 = agent→steward, 1 = steward re-escalation→escalation-watcher-auto.
# Level 2 is deliberately excluded: agents must not self-mint an L2 that
# bypasses the auto-watcher and pages a human.  The legitimate routes to L2
# are a born-at-L2 *severity* filed by a harness sentinel role (see
# BORN_AT_L2_SEVERITIES and the agent-role downgrade in server.py) or the
# promote_to_l2 handler tool.  This mirrors the existing policy that
# downgrades an agent-filed critical/urgent to 'blocking'.
_AGENT_FILABLE: dict[int, Literal[0, 1]] = {0: 0, 1: 1}
AGENT_FILABLE_LEVELS: frozenset[int] = frozenset(_AGENT_FILABLE)

# The level a promotion mints: ``escalation/src/escalation/filing.py::FilingPolicy.promoted_l2``
# files at it, ``escalation/src/escalation/ladder_gates.py::promote_identity`` asks a ceiling
# for it, and ``escalation/src/escalation/server.py::promote_to_l2`` names it in its identity
# warning, so all three state one level.
PROMOTED_LEVEL: Literal[2] = 2


def parse_filable_level(level: object) -> Literal[0, 1] | None:
    """*level* narrowed to an agent-filable entry level, else None.

    The check and the narrowing have this one home, so a caller needs no cast.
    A bool is refused although it is an int subclass, so ``level=True`` is not
    read as level 1.
    """
    if isinstance(level, bool) or not isinstance(level, int):
        return None
    return _AGENT_FILABLE.get(level)

# Legal values for Escalation.resolution_class (escalation-lifecycle-dashboard-prd.md
# Seam 1).  Used to validate the resolve/dismiss chokepoint's optional
# resolution_class param and return a clear error naming the legal
# values rather than silently accepting an arbitrary string.
#
# 'moot-terminal-subject' (task 2724) is the DISTINCT, non-benign stamp the
# escalation-revalidation sweep writes when it auto-closes an allowlisted L2
# whose subject task went terminal (done/cancelled).  It is deliberately
# neither 'benign' nor 'actionable' so swept records stay auditable — the
# dashboard's effective_benign/_origin_block/_workflow_block count it as
# classified+stamped but bucket it into neither, preserving the evidence the
# old 'benign' mis-label destroyed.
#
# 'stale-strand' (task 3172) is the DISTINCT, non-benign stamp
# EscalationQueue.dismiss_all_pending writes for a level-0 escalation that had
# already been pending for >= strand_age_secs when the orchestrator restarted
# and swept it.  Like 'moot-terminal-subject' it is deliberately neither
# 'benign' nor 'actionable' so a strand stays auditable after the sweep that
# closed it.  It EXTENDS this vocabulary rather than forking a second
# classification scheme (task 3172: coordinate, do not fork).
#
# The origin incident is what this member exists to make legible: esc-5189-7
# had been pending 20h58m with a workflow parked on it, while esc-5685-1 had
# been pending ~90s — a genuine strand and an ordinary restart artifact.  The
# old single 'benign' stamp made the two records indistinguishable, so the
# only durable trace of a 20h strand read as routine restart noise.
#
# 'addressed', 'observation-consumed', 'converted' and 'status-info' are the
# info-L0 disposition classes (plans/info-l0-disposition-router-prd.md D14):
# 'addressed' means a reviewer verified the note fixed; 'observation-consumed'
# means a pure observation was closed at exit; 'converted' means a
# curator-created task now carries the work; 'status-info' means a mechanical
# notice was closed per class, with an aggregate L1.  Like
# 'moot-terminal-subject' they are deliberately neither 'benign' nor
# 'actionable'.  The decision vocabulary lives in
# escalation/src/escalation/disposition.py.
#
# NOTE_TO_FILE_CLASS is stamped only by escalate_info(note_to_file=True), filed
# resolved at filing; like 'moot-terminal-subject' it is neither benign nor
# actionable.  Rationale: plans/plan-deviation-recording-prd.md D2.
#
# 'stale-premise' (task 3048) is the DISTINCT, non-benign stamp written when a
# dependency_capability record is dismissed because its premise (the cited
# dependency is still a dependency of the blocked task, still terminal, and
# still declares the check) was withdrawn; like 'moot-terminal-subject' it is
# neither benign nor actionable.
NOTE_TO_FILE_CLASS: str = 'note-to-file'
# Named so a caller precomputing a close (fused-memory's refile preview, task
# 3124) spells it from here rather than retyping the literal.
MOOT_TERMINAL_SUBJECT: str = 'moot-terminal-subject'
RESOLUTION_CLASSES: frozenset[str] = frozenset({
    'benign', 'actionable', MOOT_TERMINAL_SUBJECT, 'stale-strand',
    'addressed', 'observation-consumed', 'converted', 'status-info',
    NOTE_TO_FILE_CLASS, 'stale-premise',
})


def is_sentinel_subject(task_id: str) -> bool:
    """True when *task_id* is a harness sentinel's dunder id, naming no store task; the shared predicate task 5501 adopts."""
    # Eventual replacement: plans/review-all-s1-one-escalation-filing-entry-point-prd.md::Sentinel
    return task_id.startswith('__')


class Sentinel(StrEnum):
    """The registry of system escalation task ids: records about no store task.

    It holds the ids measured at base 8a5dc2dd3a, from ``*_TASK_ID``-style
    constants and ``Escalation(...)`` constructions.  Every dunder id must be
    registered here.  It is NOT complete for non-dunder ids: ids that a filer
    passes through the MCP door as a plain argument (for example
    ``transcript-retention-sweep``, ``quality-snapshot-<project>`` and
    ``legibility-<source>-<project>`` from ``scripts/``) still file as a
    ``TaskSubject``, and are added here as their filers migrate.

    Values are byte-identical to the literals the filers wrote before this
    registry existed, so open records keep matching on ``task_id``.  A member's
    name is the upper-snake of its value, with dunders stripped and ``-``,
    ``.`` and ``:`` mapped to ``_`` (``recon-`` is ``RECON_RUN``).  A member in
    :data:`PREFIX_SENTINELS` is a prefix: the filed id is its value followed by
    a qualifier.  ``escalation/filing.py::subject_for`` parses an id against
    this registry, and a draft refuses a bare task id that collides with it.
    """

    # Exact dunder sentinels (one record family each).
    ANCHOR_COVERAGE_LOW = '__anchor_coverage_low__'
    ANCHORLESS_RATE = '__anchorless_rate__'
    API_DEGRADED = '__api_degraded__'
    BACKFILL_OVERSTAY_RATE = '__backfill_overstay_rate__'
    CONTINUITY_PROBE = '__continuity_probe__'
    DESCOPE_GATE_GIT_ERROR_STORM = '__descope_gate_git_error_storm__'
    DRIFT = '__drift__'
    ENV_DRIFT = '__env_drift__'
    EWA_RATE = '__ewa_rate__'
    EWA_RATE_STREAK = '__ewa_rate_streak__'
    FLAKE_DEBT_DUE_STALE = '__flake_debt_due_stale__'
    FM_READ_STORM = '__fm_read_storm__'
    INFO_L0_CONVERSION_OVERFLOW = '__info_l0_conversion_overflow__'
    LANDING_GIT_ERROR_STORM = '__landing_git_error_storm__'
    LANE_RECORD_DIVERGENCE = '__lane_record_divergence__'
    LANE_RECORD_DRIFT = '__lane_record_drift__'
    MERGE_BATCH_STATE = '__merge_batch_state__'
    MERGE_RESOURCE_LEAK = '__merge_resource_leak__'
    MERGE_SCAN = '__merge_scan__'
    MERGE_SCAN_AUTO_OFF = '__merge_scan_auto_off__'
    MERGE_SCREEN_UNAVAILABLE = '__merge_screen_unavailable__'
    MERGE_VERIFY_BASE_DIVERGENCE = '__merge_verify_base_divergence__'
    MERGE_WORKER_LOOP_DIED = '__merge_worker_loop_died__'
    NO_LANDINGS_BREAKER = '__no_landings_breaker__'
    PARK_STOP = '__park_stop__'
    PARK_STOP_STREAK = '__park_stop_streak__'
    POOL_STORAGE_ABSENT = '__pool_storage_absent__'
    PROGRESS_AGE_UNREADABLE = '__progress_age_unreadable__'
    PTODO_LIVENESS_SWEEP = '__ptodo_liveness_sweep__'
    QUEUED_WORK_PAUSED = '__queued_work_paused__'
    RESUME_RECORD_WRITE_FAILURE = '__resume_record_write_failure__'
    SCHEDULER = '__scheduler__'
    SESSION_CONFIG_DIR_AMBIGUOUS = '__session_config_dir_ambiguous__'
    SESSION_RESUME_STORM = '__session_resume_storm__'
    STALE_L0_STRAND_SURFACE = '__stale_l0_strand_surface__'
    STALE_L0_STRAND_SWEEP = '__stale_l0_strand_sweep__'
    STARVATION_AUTO_PIN_CAP = '__starvation_auto_pin_cap__'
    TASK_META_GC = '__task_meta_gc__'
    TEST_UNIT_CACHE = '__test_unit_cache__'
    TRANSCRIPT_ARCHIVAL_STORM = '__transcript_archival_storm__'
    VERIFY_CROSS_CHECK = '__verify_cross_check__'
    WARM_BASE_HARD_DOWN = '__warm_base_hard_down__'
    WARM_BASE_PIN_FAILED = '__warm_base_pin_failed__'
    WARM_COLD_SHADOW = '__warm_cold_shadow__'
    WARM_COLD_SHADOW_UNPARSEABLE = '__warm_cold_shadow_unparseable__'
    WARM_LANE_STRUCTURAL_EXHAUSTION = '__warm_lane_structural_exhaustion__'
    WATCHER_SUPERVISOR = '__watcher_supervisor__'
    # Dunder prefixes: the id is the value followed by a qualifier.
    AGENT_HOST_BENCHED = '__agent_host_benched__'
    BACKGROUND_SERVICE_FAILING = '__background_service_failing__'
    BUILD_CACHE_DEGRADED = '__build_cache_degraded__'
    COLD_BUILD_FALLBACK = '__cold_build_fallback__'
    GATE_REAPER_STALE = '__gate_reaper_stale__'
    INFO_L0_STATUS_INFO = '__info_l0_status_info_'
    LANE_DETACH_REFUSED = '__lane_detach_refused__'
    MERGE_COALESCE_LIVE_ORIGINAL = '__merge_coalesce_live_original__'
    MERGE_GATE_UNMEASURED_STORM = '__merge_gate_unmeasured_storm__:'
    MERGE_LIFECYCLE_TRANSITION_REJECTED = '__merge_lifecycle_transition_rejected__'
    MERGE_PHANTOM_FINALIZE_HEAD = '__merge_phantom_finalize_head__'
    MERGE_REQUEST_STUCK = '__merge_request_stuck__'
    OFFLINE_LANE = '__offline_lane__'
    PROGRESS_STALL = '__progress_stall__'
    QUEUED_WORK_REQUEUE_STORM = '__queued_work_requeue_storm__:'
    RECOVERY_VETO_STREAK = '__recovery_veto_streak__'
    VERIFY_HOST_LOW_DISK = '__verify_host_low_disk__'
    VERIFY_HOST_SKEW = '__verify_host_skew__'
    VERIFY_HOST_UNREACHABLE = '__verify_host_unreachable__'
    VERIFY_WORKTREE_CONTENTION = '__verify_worktree_contention__'
    ZERO_PROGRESS_REQUEUE = '__zero_progress_requeue__'
    # Exact hyphenated / dotted anchors.
    ADJUDICATOR_BUDGET_DEFECT = 'adjudicator-budget-defect'
    AUTO_CONSOLIDATION = 'auto-consolidation'
    CANDIDATE_KEY_MIGRATION = 'candidate-key-migration'
    CONFIG_UNKNOWN_KEYS_STARTUP = 'config-unknown-keys-startup'
    DASHBOARD_WATCHDOG_RESTART_CEILING = 'dashboard-watchdog-restart-ceiling'
    DIRTY_PROJECT_ROOT_STARTUP = 'dirty-project-root-startup'
    DURABLE_WRITE_DEAD_LETTER = 'durable-write-dead-letter'
    ENTITY_MINT_STORM = 'entity-mint-storm'
    FOLLOWUP_PROMOTION_FAILURE = 'followup-promotion-failure'
    FUSED_MEMORY_DRAIN_TIMEOUT = 'fused-memory-drain-timeout'
    FUSED_MEMORY_ON_MERGE_RESTART = 'fused-memory-on-merge-restart'
    HOST_HALF_SUCCESSOR_FAILURE = 'host-half-successor-failure'
    INV12_OWNER_SWEEP = 'inv12-owner-sweep'
    L2_AMENDMENT_TRUNCATION = 'l2-amendment-truncation'
    L2_ROOT_CAUSE_OVERFOLD = 'l2-root-cause-overfold'
    LINK_HEAL_ADJUDICATOR = 'link-heal-adjudicator'
    LINK_HEAL_BACKLOG = 'link-heal-backlog'
    LINK_HEAL_CALIBRATION = 'link-heal-calibration'
    LINK_HEAL_CORRECTS_SHARE = 'link-heal-corrects-share'
    LINK_HEAL_MISFILE_SHARE = 'link-heal-misfile-share'
    LINK_HEAL_RUN_REPORT = 'link-heal-run-report'
    LINK_HEAL_WRITE_FAILURE = 'link-heal-write-failure'
    MARKUP_GUARD = 'markup-guard'
    MARKUP_RESIDUE = 'markup-residue'
    MARKUP_TRIPWIRE = 'markup-tripwire'
    MCP_MARKUP_RESIDUE = 'mcp-markup-residue'
    MCP_MARKUP_STORM = 'mcp-markup-storm'
    MEM0_UPDATE_STORM = 'mem0-update-storm'
    MEM0_WRITE_RETRY_BACKLOG = 'mem0-write-retry-backlog'
    MEMORY_EVAL_PROGRAM = 'memory-eval-program'
    MEMORY_METADATA_UNKNOWN_KEY_STORM = 'memory-metadata-unknown-key-storm'
    MEMORY_METADATA_REJECTED = 'memory_metadata.rejected'
    MEMORY_METADATA_SCHEMA_WARNING = 'memory_metadata.schema_warning'
    MERGE_FLAKE_SUPPRESSION_STORM = 'merge-flake-suppression-storm'
    ORCHESTRATOR_SELF_REDEPLOY = 'orchestrator-self-redeploy'
    ORCHESTRATOR_STARTUP_CRASH_LOOP = 'orchestrator-startup-crash-loop'
    OVERTAKEN_CLAIMS_BACKLOG = 'overtaken-claims-backlog'
    OVERTAKEN_CLAIMS_BATCH_FAILURES = 'overtaken-claims-batch-failures'
    OVERTAKEN_CLAIMS_OVERTAKEN_BAND = 'overtaken-claims-overtaken-band'
    OVERTAKEN_CLAIMS_UNCLEAR_SHARE = 'overtaken-claims-unclear-share'
    OVERTAKEN_CLAIMS_WRITES_WITHHELD = 'overtaken-claims-writes-withheld'
    PLAN_ROUTE_CAPPED = 'plan-route-capped'
    PLAN_TOOLS_MARKUP_RESIDUE = 'plan-tools-markup-residue'
    PLAN_TOOLS_MARKUP_STORM = 'plan-tools-markup-storm'
    PROVIDER_BILLING_EXHAUSTED = 'provider-billing-exhausted'
    REFERENT_REPAIR_STORM = 'referent-repair-storm'
    RESERVE_ADMIT_TIERS_STARTUP = 'reserve-admit-tiers-startup'
    RESERVE_SLOT_WAIT = 'reserve-slot-wait'
    TASK_CURATOR = 'task-curator'
    TASK_PATH_GUARD = 'task-path-guard'
    TASK_PATH_GUARD_OVERRIDE = 'task-path-guard-override'
    TRANSCRIPT_SECRET_SWEEP_SHORTFALL = 'transcript-secret-sweep-shortfall'
    UUID_PREFIX_STORM = 'uuid-prefix-storm'
    VERIFY_CACHE_KILL_SWITCH = 'verify-cache-kill-switch'
    VERDICT_TOOLS_MARKUP_RESIDUE = 'verdict-tools-markup-residue'
    VERDICT_TOOLS_MARKUP_STORM = 'verdict-tools-markup-storm'
    WRITE_CLASSIFIER_FALLBACK_STORM = 'write-classifier-fallback-storm'
    WRITE_JOURNAL_INSERT_RATE_CEILING = 'write-journal-insert-rate-ceiling'
    WRITE_JOURNAL_SIZE_CEILING = 'write-journal-size-ceiling'
    WRITE_TRIAGE_FAIL_OPEN = 'write-triage-fail-open'
    # Hyphenated / colon prefixes: the id is the value followed by a qualifier.
    CURATION_BACKLOG = 'curation-backlog-'
    FLAKE_REGRESSED_AFTER_RESOLUTION = 'flake-regressed-after-resolution:'
    GRAPH = 'graph:'
    INV12_FINDING = 'inv12-finding:'
    LANE_LIFECYCLE = 'lane-lifecycle-'
    MAIN_SWEEP = 'main-sweep-'
    MCP_PROJECT_ROOT_MISMATCH = 'mcp-project-root-mismatch-'
    ORCHESTRATOR_CRASH_LOOP = 'orchestrator-crash-loop-'
    ORCHESTRATOR_STARTUP = 'orchestrator-startup-'
    PIPELINE_LANDING_TRIPWIRE = 'pipeline-landing-tripwire-'
    RECON_RUN = 'recon-'
    RECON_ESD_GROWTH_SWEEP = 'recon-esd-growth-sweep:'
    REVIEW = 'review-'
    UNVERIFIED_CLAIM = 'unverified-claim-'


#: The Sentinel members that are prefixes rather than whole ids.
PREFIX_SENTINELS: frozenset[Sentinel] = frozenset({
    Sentinel.AGENT_HOST_BENCHED,
    Sentinel.BACKGROUND_SERVICE_FAILING,
    Sentinel.BUILD_CACHE_DEGRADED,
    Sentinel.COLD_BUILD_FALLBACK,
    Sentinel.GATE_REAPER_STALE,
    Sentinel.INFO_L0_STATUS_INFO,
    Sentinel.LANE_DETACH_REFUSED,
    Sentinel.MERGE_COALESCE_LIVE_ORIGINAL,
    Sentinel.MERGE_GATE_UNMEASURED_STORM,
    Sentinel.MERGE_LIFECYCLE_TRANSITION_REJECTED,
    Sentinel.MERGE_PHANTOM_FINALIZE_HEAD,
    Sentinel.MERGE_REQUEST_STUCK,
    Sentinel.OFFLINE_LANE,
    Sentinel.PROGRESS_STALL,
    Sentinel.QUEUED_WORK_REQUEUE_STORM,
    Sentinel.RECOVERY_VETO_STREAK,
    Sentinel.TEST_UNIT_CACHE,
    Sentinel.VERIFY_HOST_LOW_DISK,
    Sentinel.VERIFY_HOST_SKEW,
    Sentinel.VERIFY_HOST_UNREACHABLE,
    Sentinel.VERIFY_WORKTREE_CONTENTION,
    Sentinel.ZERO_PROGRESS_REQUEUE,
    Sentinel.CURATION_BACKLOG,
    Sentinel.FLAKE_REGRESSED_AFTER_RESOLUTION,
    Sentinel.GRAPH,
    Sentinel.INV12_FINDING,
    Sentinel.LANE_LIFECYCLE,
    Sentinel.MAIN_SWEEP,
    Sentinel.MCP_PROJECT_ROOT_MISMATCH,
    Sentinel.ORCHESTRATOR_CRASH_LOOP,
    Sentinel.ORCHESTRATOR_STARTUP,
    Sentinel.PIPELINE_LANDING_TRIPWIRE,
    Sentinel.RECON_RUN,
    Sentinel.RECON_ESD_GROWTH_SWEEP,
    Sentinel.REVIEW,
    Sentinel.UNVERIFIED_CLAIM,
})


@dataclass
class Escalation:
    id: str  # "esc-{task_id}-{seq}"
    task_id: str
    agent_role: str
    severity: str  # a Severity value, parsed to its member at construction
    category: str  # a registered EscalationCategory becomes its member at construction; registration is enforced at queue submit, never on rehydration
    summary: str  # one-line
    detail: str = ''  # full context
    suggested_action: str = ''  # expand_scope, create_followup_task, abort_task, etc.
    timestamp: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    status: str = 'pending'  # an EscalationStatus value, parsed to its member at construction
    resolution: str | None = None  # filled by handler
    worktree: str | None = None  # path to worktree
    workflow_state: str | None = None  # what state the agent was in
    level: int = 0  # 0 = L0 agent→steward, 1 = L1 steward/workflow→escalation-watcher-auto, 2 = L2 escalation-watcher-auto→human
    resolved_at: str | None = None
    resolved_by: str | None = None  # "steward" | "interactive" | "auto-dismissed"
    resolution_turns: int | None = None  # conversation turns to resolve
    dedupe_count: int = 0  # number of duplicate submissions folded into this parent
    dedupe_children: list[str] = field(default_factory=list)  # ids of folded duplicates
    dedupe_fingerprint: str | None = None  # content fingerprint for A7a/A7b recon dedup
    # Count of oldest NON-HEAD child ids shed to the `queue._MAX_DEDUPE_CHILDREN`
    # cap.  The TRUE provenance total is `len(dedupe_children) +
    # dedupe_children_truncated`, so the loss stays assertable FROM THE RECORD
    # and is never log-only (INV-8), exactly as for amendments_truncated and
    # root_cause_variants_truncated below.
    #
    # `dedupe_count` is NOT affected by the cap and must never be: it is the
    # load-bearing recurrence signal (a recon-watcher drain sorts the
    # longest-rotting gates by it, and `sweep._pick_richer` ranks on it), while
    # `dedupe_children` is provenance only.  The cap separates the two on
    # purpose — the SIGNAL is uncapped, the PROVENANCE is bounded.
    #
    # Retention is HEAD-PRESERVING rather than the pure oldest-shed used above:
    # unlike `amendments`, this list has no external anchor for the fold's
    # origin, so the first `queue._MAX_DEDUPE_CHILDREN_HEAD` ids are kept and
    # the oldest NON-head ones are shed.
    #
    # SOLE WRITER / sole trimmer: `queue.attach_dedupe_child`.  Zero migration by
    # the same from_dict __dataclass_fields__ filter as every field below:
    # legacy JSON without the key deserialises to 0, to_dict's asdict()
    # serialises it for free, and queue.submit / submit_resolved /
    # _atomic_write / resolve / park / stamp_triage need NO change (they are
    # field-agnostic passthroughs or RMW-on-hydrated-record).
    dedupe_children_truncated: int = 0
    # L2 cluster fields — empty defaults keep L0/L1 escalations bit-identical on disk.
    # Old JSON files (pre-L2) deserialise correctly via from_dict's __dataclass_fields__
    # filter: absent keys map to the dataclass defaults without any migration required.
    members: list[str] = field(default_factory=list)  # member L1 escalation ids (cluster composition)
    # Member id -> ISO time a promote_to_l2 fold appended it.  Members present
    # at creation are absent: they joined at `timestamp`.  SOLE WRITER:
    # `queue.add_members_to_l2`.  Zero migration via the from_dict filter.
    member_folded_at: dict[str, str] = field(default_factory=dict)
    root_cause: str = ''  # root-cause hypothesis; dedup key for pending-L2 lookup, matched on its CANONICAL form (task 3998) but stored verbatim
    options: list[str] = field(default_factory=list)  # proposed resolution options ['A: ...', 'B: ...']
    # Structured raw-OBSERVATION entries backing this escalation (task 2558).
    # Each is a {observation, measured_at, ref} dict recording a measurement
    # (HEAD SHA, rerun result, raw exit code) — never a causal diagnosis.
    # Empty default keeps existing free-form escalations bit-identical on disk;
    # legacy JSON without the key deserialises to [] via the from_dict
    # __dataclass_fields__ filter — zero migration, same pattern as members /
    # train_state above.  The entry shape is checked at construction
    # (__post_init__); an entry's extra keys are kept untouched.
    evidence: list[EvidenceEntry] = field(default_factory=list)
    # PRD § 9.8 — per-train context for park-prefix derail L2 escalations.
    # None for all non-train escalations; legacy JSON (pre-field) deserialises to None
    # via the from_dict __dataclass_fields__ filter — no migration required.
    train_state: TrainState | None = None
    # PRD δ (task 3709) — FalkorDB index-provisioning drift context for
    # `recon_missing_index` escalations filed by the reconciliation harness's
    # index drift detector.  None for every other escalation kind; legacy JSON
    # (pre-field) deserialises to None via the from_dict __dataclass_fields__
    # filter — zero migration, same pattern as members / train_state above.
    # to_dict's asdict() serialises it for free, and submit / submit_resolved /
    # _atomic_write / resolve / park / stamp_triage are field-agnostic
    # passthroughs that need no change.
    index_health: IndexHealthState | None = None
    # Task 7514 — the dependency that declares the failing delivered check, for
    # `dependency_capability` escalations filed by the harness, and for
    # `delivered_check_flipped` records (task 15422), where the owner is the
    # record's own task.  None for every
    # other escalation kind; legacy JSON (pre-field) deserialises to None via the
    # from_dict __dataclass_fields__ filter — zero migration, same pattern as
    # train_state / index_health above.
    delivered_check_owner: DeliveredCheckOwner | None = None
    # Task 8795 — the red verify's identity, filed by TaskWorkflow._mark_blocked; zero migration via the from_dict filter.
    verify_failure: VerifyFailure | None = None
    # Born-at-L2 human-gate payload, filed only by orchestrator/src/orchestrator/
    # deterministic_runner.py::build_gate_escalation_fields; zero migration via the from_dict filter.
    review_due: ReviewDueState | None = None
    # Why a human gate filed milestone_gate rather than review_due (the
    # orchestrator/src/orchestrator/review_due.py::ReviewDueWithheld reason);
    # None on every other record.  Written only by orchestrator/src/orchestrator/
    # deterministic_runner.py::build_gate_escalation_draft; zero migration via the from_dict filter.
    review_due_withheld: str | None = None
    # C1 action chosen at resolve_issue time: a ResolveAction value, parsed to
    # its member at construction.
    # None for records resolved before α1 or for L2 cascade members: a member's
    # action is its parent L2's (the cascade_parent_id field names it), decided
    # in the queue and delivered on the member's ResolutionEvent.
    resolution_action: str | None = None
    # Set only at resolve time by EscalationQueue.resolve, and only with
    # resolution_action='restart': the next dispatch re-cuts the task fresh off main.
    recut: bool = False
    # Set only at resolve time by EscalationQueue.resolve, and only with
    # resolution_action='restart': the next dispatch archives a plan confirmed
    # before the ruling and plans fresh, keeping the branch (task 7708).
    replan: bool = False
    # Benign/actionable classification stamp (escalation-lifecycle-dashboard-prd.md
    # Seam 1).  Written ONLY at a terminal-write chokepoint — queue.resolve() or
    # queue.submit_resolved() — never author-supplied at filing time.  None means
    # unstamped — readers fall back to the effective_benign() proxy (see
    # escalation.classify).
    #
    # queue.resolve() may also CORRECT an already-written stamp, in exactly one
    # case: when it captures a late resolution (see `late_resolutions` below) on
    # a record whose stamp is the DERIVED `'benign'` an automated dismissal
    # produced, it re-stamps `'actionable'` (or the incoming explicit class) and
    # preserves the superseded value in the entry's `prior_resolution_class`.
    # An `'actionable'` or `'moot-terminal-subject'` stamp is never overwritten.
    # The "written only at a terminal-write chokepoint" invariant still holds —
    # the correction happens INSIDE resolve(), under the same per-id lock.
    resolution_class: str | None = None
    # Triage-ack annotation (NOT a resolution) — lets escalation-watcher-auto
    # rotations skip re-deriving the disposition of a still-pending L1/L2 item
    # every rotation. triaged_at/triaged_by/triage_note are stamped by
    # queue.stamp_triage(); updated_at is a separate "changed since I triaged
    # it" signal bumped elsewhere (e.g. add_members_to_l2 on real append).
    # All four are optional with zero-migration defaults: legacy JSON files
    # without these keys deserialise correctly via the from_dict
    # __dataclass_fields__ filter below — the same pattern used for
    # train_state/resolution_action/resolution_class above.
    triaged_at: str | None = None
    triaged_by: str | None = None  # server-attributed from X-Escalation-Identity when present
    triage_note: str = ''  # freshness contract: verified predicate + probe (see watcher SKILLs)
    updated_at: str | None = None  # last-substantive-change marker; None means never bumped
    # Steward's structured scope-expansion grant (task 2505) — file-level,
    # project-relative paths — consumed by the orchestrator resume path to
    # widen plan.files/metadata.files/locks. Distinct from the free-text
    # `resolution` rationale string, which stays human-readable prose.
    # Empty-list default keeps non-grant escalations bit-identical on disk;
    # legacy JSON without this key deserialises to [] via the from_dict
    # __dataclass_fields__ filter below — no migration required.
    granted_files: list[str] = field(default_factory=list)
    # The FILING incarnation's claimant identity (task 3533) — semantics are
    # documented once on `escalation.pins.classify_pins` (see the module
    # docstring's field summary above). Zero migration, same pattern as
    # members / evidence / train_state / the triage quad / granted_files
    # above: legacy JSON without this key deserialises to None via the
    # from_dict __dataclass_fields__ filter below, to_dict's asdict()
    # serialises it automatically, and queue.submit / submit_resolved /
    # _atomic_write / resolve / park / stamp_triage need NO change (they are
    # field-agnostic passthroughs or RMW-on-hydrated-record).
    # Stamped by TaskWorkflow, Harness, and the escalate_blocker/escalate_info
    # chokepoint (task 3550); None on legacy rows and from non-stamping
    # producers such as submit.py's detached CLI.
    filing_claimant_run_id: str | None = None
    # Preserved incoming framing (task 3997).  APPEND-ONLY: an amendment NEVER
    # overwrites this record's own root_cause / detail / options / summary — the
    # original human-facing framing is immutable and every incoming reframing is
    # kept alongside it.  Every writer appends through
    # `escalation/src/escalation/amendments.py::append_amendment_capped`, the
    # single home of the append-and-trim policy (it sheds the OLDEST past
    # `MAX_AMENDMENTS` there, counting each drop in amendments_truncated).  Zero migration, same pattern
    # as members / evidence / train_state / the triage quad / granted_files /
    # filing_claimant_run_id above: legacy JSON without these keys deserialises
    # to the defaults via the from_dict __dataclass_fields__ filter below,
    # to_dict's asdict() serialises them automatically, and queue.submit /
    # submit_resolved / _atomic_write / resolve / park / stamp_triage need NO
    # change (they are field-agnostic passthroughs or RMW-on-hydrated-record).
    amendments: list[Amendment] = field(default_factory=list)
    amendments_truncated: int = 0
    # BYTE-side counterpart of amendments_truncated: characters dropped by the
    # per-field caps that make the list's size (not merely its length) bounded.
    # Same zero-migration story as the two fields above.
    amendments_chars_elided: int = 0
    # Preserved LATE resolution text (task 4495, esc-3902-1).  APPEND-ONLY: a
    # capture NEVER overwrites this record's own `status` / `resolution` /
    # `resolved_at` / `resolved_by` — the terminal state downstream waiters have
    # already consumed is immutable, and every substantive resolution that
    # arrived after an automated sweep closed the record is kept alongside it.
    # See the `LateResolution` TypedDict above for the race this closes.
    # `queue.resolve()`'s already-terminal branch is the SOLE writer and also
    # the sole trimmer (it sheds the OLDEST past `amendments.py::MAX_LATE_RESOLUTIONS`,
    # counting each drop in late_resolutions_truncated).  Zero migration, same
    # pattern as members / evidence / train_state / the triage quad /
    # granted_files / filing_claimant_run_id / amendments above: legacy JSON
    # without these keys deserialises to the defaults via the from_dict
    # __dataclass_fields__ filter below, to_dict's asdict() serialises them
    # automatically, and queue.submit / submit_resolved / _atomic_write /
    # resolve / park / stamp_triage need NO change (they are field-agnostic
    # passthroughs or RMW-on-hydrated-record).
    late_resolutions: list[LateResolution] = field(default_factory=list)
    late_resolutions_truncated: int = 0
    # BYTE-side counterpart of late_resolutions_truncated: characters dropped by
    # the per-entry cap that makes the list's SIZE (not merely its length)
    # bounded.  Exactly mirrors the amendments_truncated / amendments_chars_elided
    # pair above, and has the same zero-migration story as the two fields above.
    late_resolutions_chars_elided: int = 0
    # The DISTINCT PRE-CANONICAL root_cause spellings that have folded into this
    # L2 (task 3998), the record's own spelling seeded first.  Canonicalising the
    # root-cause match makes MORE promotes fold BY DESIGN, so its failure mode is
    # OVER-folding — distinct causes silently merged under one canonical key —
    # and the set of mutually-distinct spellings one cluster has been addressed
    # by is that failure's only observable signature.
    #
    # NOT DERIVABLE FROM `amendments`, which is why this is a field and not a
    # scan: that list sheds its OLDEST entries at
    # `escalation/src/escalation/amendments.py::MAX_AMENDMENTS` and elides each
    # field at `MAX_AMENDMENT_LINE_CHARS` there, so a derived count would
    # silently plateau and then UNDER-report precisely during the runaway the
    # count exists to catch — reintroducing the silent suppression it is meant to
    # close.
    #
    # The count that matters is `len(root_cause_variants) +
    # root_cause_variants_truncated`, so the loss at the cap stays assertable
    # FROM THE RECORD and is never log-only (INV-8).  `queue.add_members_to_l2`
    # is the SOLE writer and sole trimmer (oldest-shed past
    # `queue._MAX_ROOT_CAUSE_VARIANTS`, each drop counted), exactly as for
    # `amendments`.  Zero migration by the same from_dict __dataclass_fields__
    # filter as every field above.
    root_cause_variants: list[str] = field(default_factory=list)
    root_cause_variants_truncated: int = 0
    # The evidence commit whose landing this filing could NOT attribute — the
    # `verdict.probe['citation']` of the rejected landing-evidence verdict
    # (task 4499).  Written at FILING time by
    # `orchestrator.merge_lane.landing_evidence::file_unattributed_landing_escalation`,
    # and read back AFTER the record has been resolved as the identity half of
    # the `(task_id, category, citation_sha)` triple that suppresses an
    # identical refile.  That read-after-resolve is the whole point: the reject
    # condition is ABSORBING (main only moves forward, so lines that stopped
    # surviving stay gone), so once the auto-watcher closes the L1 the
    # pending-only `has_open_l1` guard goes False and the very next tick refiles
    # the same finding — a close-then-refile ping-pong. Matching on the citation
    # makes "this exact evidence was already adjudicated" answerable from the
    # archived resolution.
    #
    # `None` means NO EVIDENCE IDENTITY — a `no_citation` reject, or any
    # non-provenance escalation — and NEVER suppresses anything: the lookup
    # short-circuits on a falsy key, so an absent identity always files.
    #
    # `refiles_suppressed` is that suppression's INV-4 storm counter: how many
    # identical refiles this record's resolution has absorbed.  It keeps the
    # suppression a durable STRUCTURED fact rather than log-only (INV-2), the
    # same role `dedupe_count` plays for the fold path.  Deliberately
    # UNTHRESHOLDED — escalating on repeated suppression would recreate the
    # storm the suppression exists to stop.
    #
    # Zero migration, same pattern as members / evidence / train_state / the
    # triage quad / granted_files / filing_claimant_run_id / amendments /
    # root_cause_variants above: legacy JSON without these keys deserialises to
    # the defaults via the from_dict __dataclass_fields__ filter below,
    # to_dict's asdict() serialises them automatically, and queue.submit /
    # submit_resolved / _atomic_write / resolve / park / stamp_triage need NO
    # change (they are field-agnostic passthroughs or RMW-on-hydrated-record).
    # Deliberately NOT added to `_COMPACT_ESCALATION_FIELDS` (server.py) —
    # machine-internal filing bookkeeping, not triage-facing.
    citation_sha: str | None = None
    refiles_suppressed: int = 0
    # DECLARED-DEPENDENCY MARKER (task 4377) — what makes a load-bearing record
    # refusable at resolve time.  See the module docstring's field summary for
    # the load-bearing semantics; the enforcement seam is
    # `escalation/declared_pins.py::blocking_pin_declarations`, consulted by
    # `escalation/server.py::resolve_issue` as a pre-flight over the target AND
    # every cascade member.
    #
    # `pin_declared_by` names WHAT outside the escalation store relies on this
    # record staying OPEN — a deviation notice, an operator gate
    # (`'task-3546-second-deviation-notice'`, `'esc-3914-1'`) — NOT who stamped
    # it.  That asymmetry is deliberate and is why the `declare_pin` MCP tool
    # does not overwrite this from `X-Escalation-Identity` the way
    # `resolved_by` / `triaged_by` are overwritten: those are WHO-acted
    # attributions, this is what a closer must go read before spending the pin.
    # A non-empty list is the marker; `pin_declared_reason` is the free-text
    # why and is NOT itself a marker (a reason without a declarer blocks
    # nothing).
    #
    # WRITERS: a filer may construct the record already declared
    # (`orchestrator/src/orchestrator/deterministic_runner.py::curator_gate_pin`,
    # task 3346); after filing, `queue.declare_pin` is the only writer
    # (append-order, de-duplicating, blanks dropped).  Zero migration, same pattern as members / evidence /
    # train_state / the triage quad / granted_files / filing_claimant_run_id /
    # amendments / root_cause_variants above: legacy JSON without these keys
    # deserialises to []/'' via the from_dict __dataclass_fields__ filter
    # below, the empty defaults keep every existing record bit-identical on
    # disk, to_dict's asdict() serialises them for free, and queue.submit /
    # submit_resolved / _atomic_write / resolve / park / stamp_triage need NO
    # change (they are field-agnostic passthroughs or RMW-on-hydrated-record).
    pin_declared_by: list[str] = field(default_factory=list)
    pin_declared_reason: str = ''
    # SUBJECT PROJECT (task 4951) — which project this record is ABOUT, on a
    # queue shared across every project the factory operates: a structured
    # fact instead of a `detail` line readers must parse back out (INV-2).
    # `None` means UNSTAMPED — a legacy record, or a producer that does not
    # set it — never "no project", so a reader must fall back rather than
    # conclude anything from it.  The field-first reader is
    # `fused_memory/reconciliation/orphaned_recon_escalation_sweep.py::escalation_project_id`.
    # Zero migration by the same from_dict __dataclass_fields__ filter as
    # every field above.  Deliberately NOT added to
    # `_COMPACT_ESCALATION_FIELDS` (server.py) — its readers load full records;
    # the reasoning (task 5776, won't-fix) is recorded beside that tuple.
    project_id: str | None = None
    # NOTE TO FILE (plans/plan-deviation-recording-prd.md D2) — a filer-declared
    # record that requests nothing: never pending (EscalationQueue.submit), and
    # filed by EscalationQueue.submit_resolved.  Every resolution-class stamp
    # site refuses this flag without NOTE_TO_FILE_CLASS, and that class without
    # this flag, via note_to_file_class_conflict.  Zero migration via the
    # from_dict filter.
    note_to_file: bool = False
    # Trip facts from the EWA-rate detector (task 4687) and the park-stop
    # detector (task 4688) when they escalate instead of halting.  None for
    # every other escalation; zero migration via the from_dict
    # __dataclass_fields__ filter.
    ewa_rate_trip: EwaRateTripFacts | None = None
    park_stop_trip: ParkStopTripFacts | None = None
    # Sole writer: orchestrator/src/orchestrator/scheduler.py::Scheduler.trigger_retry_cap_exhausted.
    # None for every other escalation; zero migration via the from_dict filter.
    retry_cap_trip: RetryCapTripFacts | None = None
    # Task-meta GC failure facts (task 3159). None for every other escalation;
    # zero migration via the from_dict filter.
    task_meta_gc_failure: TaskMetaGcFailureFacts | None = None
    # Cancel-with-children facts as plain JSON (contract:
    # shared/src/shared/cancel_dispositions.py). Writers: the residue record (γ)
    # and the abandon persistence (δ). cancel_children holds rows_to_json
    # output, one ChildRow each; children holds the disposition map as
    # children_to_json writes it. Validation is at the δ boundary, not here.
    # None for every other escalation; zero migration via the from_dict
    # __dataclass_fields__ filter.
    cancel_children: list[dict] | None = None
    children: dict[str, dict] | None = None
    superseded_by: list[int] | None = None
    # The executor's policy-class claim (task 8422). Two writers:
    # queue.claim_policy_class sets the fields and queue.release_policy_class
    # (task 8477) clears them. A release touches only a pending record, so the
    # fields survive resolution, and a closed record still names the class it
    # was closed under. Zero migration via the from_dict filter.
    policy_class: str | None = None
    claimed_at: str | None = None
    claimed_by: str | None = None
    # The resolver's human-ruling assertion (plans/instruments-honesty-prd.md
    # decision 9). None = not asserted, which is every legacy record; True = a
    # human ruled on this record or its sitting docket item. Written only at
    # the resolve chokepoint. Zero migration via the from_dict filter.
    ruled_by_human: bool | None = None
    # The L2 whose cascade closed, or whose park holds, this member (S2 β1). Written by
    # EscalationQueue.resolve's member cascade and EscalationQueue.park; legacy records
    # gain it in sweep.py::backfill_record_facts. Zero migration via the from_dict filter.
    cascade_parent_id: str | None = None
    # The merge-halt release marker (task 3876). Sole writer:
    # queue.release_merge_halt. A record carrying halt_released_at never
    # re-owns a merge-queue halt:
    # orchestrator/src/orchestrator/merge_halt_rehydration.py::rehydrate_merge_halt
    # skips it. Zero migration via the from_dict filter.
    halt_released_at: str | None = None
    halt_release_note: str = ''
    # The store task a restart or abandon ruled on this sentinel-subject record
    # acts on (task 14098). Written at filing by a sentinel filer whose alarm
    # concerns one task. None on task-subject and legacy records. Reader:
    # escalation/src/escalation/ruling_target.py::ruling_target. Zero migration
    # via the from_dict filter.
    target_task_id: str | None = None
    # Filer-declared facts (S2 PRD C4). Zero migration via the from_dict filter.
    # The site a reader discriminates on; written at filing, and by
    # sweep.py::backfill_record_facts for legacy done-step records.
    filing_site: FilingSite | None = None
    # A stable id for this failure, declared by the filer; the default infra
    # fold key and failure_identity read it.
    failure_signature: str | None = None
    # The severity requested when the filing door downgraded it (a Severity
    # member at runtime); written by filing.py::EscalationFiler.
    original_severity: str | None = None
    # The filer's causal diagnosis, kept apart from the observations.
    hypothesis: str | None = None
    # The survivor this dismissed record duplicates (S2 PRD C5). Sole writer:
    # EscalationQueue.resolve on a dismissing close; never inherited by cascade
    # members. Zero migration via the from_dict filter.
    duplicate_of: str | None = None
    # The caller channels (S2 PRD ε, C6). Zero migration via the from_dict filter.
    # How the filing reached the server; written by the filing door.
    filed_via: CallerChannel | None = None
    # How the resolving call reached the server; stamped at resolve, park and promote.
    resolved_via: CallerChannel | None = None
    # A human identity's own resolved_by argument, kept beside the identity (D11).
    resolver_detail: str | None = None
    # Sole writer: EscalationQueue.record_unidentified_act, which only appends.
    # Zero migration via the from_dict filter.
    unidentified_acts: list[UnidentifiedAct] = field(default_factory=list)

    def __post_init__(self) -> None:
        # The closed fields are parsed here, so a record holding a value
        # outside its vocabulary cannot be constructed: every reader skips
        # such a file as unparseable (S2 PRD D3).
        self.status = parse_status(self.status, record_id=self.id)
        self.severity = parse_severity(self.severity, record_id=self.id)
        if self.resolution_action is not None:
            self.resolution_action = parse_action(self.resolution_action, record_id=self.id)
        if self.filing_site is not None:
            self.filing_site = parse_filing_site(self.filing_site, record_id=self.id)
        if self.original_severity is not None:
            self.original_severity = parse_original_severity(self.original_severity, record_id=self.id)
        if self.filed_via is not None:
            self.filed_via = parse_caller_channel(self.filed_via, field_name='filed_via', record_id=self.id)
        if self.resolved_via is not None:
            self.resolved_via = parse_caller_channel(
                self.resolved_via, field_name='resolved_via', record_id=self.id,
            )
        # An unregistered category rehydrates verbatim (task 5257): registration
        # is enforced at queue submit, never on rehydration.
        with contextlib.suppress(ValueError):
            self.category = EscalationCategory(self.category)
        check_evidence(self.evidence, self.id)
        check_unidentified_acts(self.unidentified_acts, self.id)

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2)

    @classmethod
    def from_dict(cls, data: dict) -> Escalation:
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})

    @classmethod
    def from_json(cls, text: str) -> Escalation:
        """Parse one record document; a valid JSON non-object is a TypeError.

        Without the check, ``'[]'`` or ``'null'`` would reach :meth:`from_dict`
        and raise AttributeError, which aborted any scan that met one such file.
        TypeError is the one class every record reader's parse-error tuple
        catches, the narrow ones included: ``queue.py::_parse_record`` and
        ``scan.py::_SCAN_PARSE_ERRORS`` leave bare ValueError out on purpose.
        """
        data = json.loads(text)
        if not isinstance(data, dict):
            raise TypeError(
                f'escalation record must be a JSON object, got {type(data).__name__}'
            )
        return cls.from_dict(data)


@dataclass(frozen=True)
class ResolutionEvent:
    """What the queue's resolve callback receives for one resolved, parked or cascaded record.

    *record* is a copy, so mutating it changes nothing in the queue. The
    ``ruling_*`` fields name the record whose resolution issued the action:
    the record itself, or the cascade parent that closed or holds it. A closed
    member's ruling is the parent its ``record.cascade_parent_id`` names; a
    held member's is the L2 parking it, which can differ, since a park keeps
    a co-parent the member already names.
    *action_stated* says whether that ruling named its action, or
    *effective_action* is the default a bare close implies. Built only by
    ``escalation/src/escalation/resolution_events.py::resolution_event``.
    """

    record: Escalation
    effective_action: ResolveAction
    action_stated: bool
    kind: Literal['resolved', 'parked']
    recut: bool
    ruling_record_id: str
    ruling_resolved_at: str | None


_EVIDENCE_KEYS: tuple[str, ...] = ('observation', 'measured_at', 'ref')


def _shape_error(field: str, value: object, expected: str, record_id: str) -> UnknownEscalationValue:
    return UnknownEscalationValue(field, value, (), record_id, expected=expected)


def _first_non_str_key(entry: dict[Any, Any]) -> str | None:
    return next((key for key in _EVIDENCE_KEYS if not isinstance(entry.get(key), str)), None)


def _is_evidence_entry(entry: dict[Any, Any]) -> TypeGuard[EvidenceEntry]:
    return _first_non_str_key(entry) is None


def parse_evidence(raw: object, *, record_id: str) -> list[EvidenceEntry]:
    """*raw* narrowed to a list of EvidenceEntry, else UnknownEscalationValue naming its first fault.

    Each entry is kept as given, extra keys included.
    """
    if not isinstance(raw, list):
        raise _shape_error(
            'evidence', raw, 'a list of dicts with str observation, measured_at and ref',
            record_id,
        )
    entries: list[EvidenceEntry] = []
    for index, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise _shape_error(
                f'evidence[{index}]', entry,
                'a dict with str observation, measured_at and ref', record_id,
            )
        if not _is_evidence_entry(entry):
            key = _first_non_str_key(entry)
            raise _shape_error(f'evidence[{index}].{key}', entry.get(key, ABSENT), 'a str', record_id)
        entries.append(entry)
    return entries


def check_evidence(evidence: object, record_id: str) -> None:
    """Raise UnknownEscalationValue unless *evidence* is a list of EvidenceEntry dicts."""
    parse_evidence(evidence, record_id=record_id)


def _is_timestamp_with_offset(raw: object) -> bool:
    if not isinstance(raw, str):
        return False
    try:
        return datetime.fromisoformat(raw).utcoffset() is not None
    except ValueError:
        return False


#: Each UnidentifiedAct key, the test its value must pass, and that test in words.
_UNIDENTIFIED_ACT_KEYS: tuple[tuple[str, Callable[[object], bool], str], ...] = (
    ('tool', lambda raw: isinstance(raw, str), 'a str'),
    ('action', lambda raw: raw is None or isinstance(raw, str), 'a str or null'),
    (
        'level',
        lambda raw: raw is None or (isinstance(raw, int) and not isinstance(raw, bool)),
        'an int or null',
    ),
    ('at', _is_timestamp_with_offset, 'an ISO timestamp with a UTC offset'),
)


def check_unidentified_acts(acts: object, record_id: str) -> None:
    """Raise UnknownEscalationValue unless *acts* is a list of UnidentifiedAct dicts."""
    if not isinstance(acts, list):
        raise _shape_error('unidentified_acts', acts, 'a list of UnidentifiedAct dicts', record_id)
    for index, act in enumerate(acts):
        if not isinstance(act, dict):
            raise _shape_error(
                f'unidentified_acts[{index}]', act, 'a dict with tool, action, level and at', record_id,
            )
        for key, holds, expected in _UNIDENTIFIED_ACT_KEYS:
            value = act.get(key, ABSENT)
            if not holds(value):
                raise _shape_error(f'unidentified_acts[{index}].{key}', value, expected, record_id)


class DeclaresFailureIdentity(Protocol):
    """What declared_failure_identity reads: an Escalation, or a filing draft."""

    @property
    def failure_signature(self) -> str | None: ...

    @property
    def dedupe_fingerprint(self) -> str | None: ...


def declared_failure_identity(esc: DeclaresFailureIdentity) -> str | None:
    """The failure identity *esc*'s filer declared: its failure_signature, else its
    dedupe_fingerprint, else None. An empty string counts as undeclared."""
    return esc.failure_signature or esc.dedupe_fingerprint or None


_LEGACY_IDENTITY_SUMMARY_CHARS = 120


def failure_identity(esc: Escalation) -> str:
    """*esc*'s declared failure identity, else ``category:normalised-summary``.

    The legacy form is orchestrator/src/orchestrator/harness.py::Harness._reblock_signature's
    rule: the summary whitespace-collapsed and lowercased, cut at 120 characters,
    with the category not counted.
    """
    declared = declared_failure_identity(esc)
    if declared is not None:
        return declared
    normalised = ' '.join((esc.summary or '').split()).lower()
    return f'{esc.category}:{normalised[:_LEGACY_IDENTITY_SUMMARY_CHARS]}'


EVAL_LANE_CONTAINMENT_RESOLVER = 'escalation-eval-lane-containment'
PRE_SUBMIT_CHECK_RESOLVER = 'escalation-mcp-pre-submit-check'
_FILING_RESOLVERS = frozenset({EVAL_LANE_CONTAINMENT_RESOLVER, PRE_SUBMIT_CHECK_RESOLVER})


def closed_at_filing(escalation: Escalation) -> bool:
    """Was *escalation* closed as it was filed — a note to file, or the server's eval-lane containment or terminal-task auto-close — so that no one ruled on it?"""
    return (
        escalation.note_to_file
        or escalation.resolution_class == NOTE_TO_FILE_CLASS
        or escalation.resolved_by in _FILING_RESOLVERS
    )


def recut_action_conflict(resolution_action: str | None, recut: bool) -> str | None:
    """Why *recut* cannot qualify *resolution_action*, else None."""
    if not recut or resolution_action == 'restart':
        return None
    return f"recut=True applies only to action='restart'; got action={resolution_action!r}"


def replan_action_conflict(resolution_action: str | None, replan: bool) -> str | None:
    """Why *replan* cannot qualify *resolution_action*, else None."""
    if not replan or resolution_action == 'restart':
        return None
    return f"replan=True applies only to action='restart'; got action={resolution_action!r}"


# The wire code of every refusal of a duplicate_of (S2 PRD C5).
INVALID_DUPLICATE_OF_CODE: str = 'invalid_duplicate_of'


class DuplicateOfRefused(ValueError):
    """A close named a ``duplicate_of`` it cannot carry; raised before anything is written.

    :attr:`code` is the wire code ``escalation/src/escalation/server.py::resolve_issue``
    answers with.
    """

    code = INVALID_DUPLICATE_OF_CODE


def duplicate_of_conflict(record_id: str, duplicate_of: str | None, *, dismiss: bool) -> str | None:
    """Why *record_id* cannot be stamped ``duplicate_of=``*duplicate_of*, else None.

    The one definition of the structural rule (S2 PRD C5): only a dismissing close
    names a survivor, and never the record itself. Whether the survivor exists, and
    what it is, is :func:`duplicate_of_survivor_conflict`'s question.
    """
    if duplicate_of is None:
        return None
    if not dismiss:
        return (
            f'duplicate_of={duplicate_of!r} on escalation {record_id}: only a dismissing '
            'close may name the record it duplicates'
        )
    if duplicate_of == record_id:
        return f'duplicate_of on escalation {record_id} names the record itself'
    return None


def duplicate_of_survivor_conflict(
    record_id: str, duplicate_of: str, survivor: Escalation | None,
) -> str | None:
    """Why *survivor*, the record a store read for *duplicate_of*, cannot be *record_id*'s survivor, else None.

    The one definition of the survivor rule (S2 PRD C5), judged on the id the survivor
    carries, never on the caller's string. A store finds a record through the
    filesystem, so an alias such as ``./<id>`` reads a record whose id differs from it.
    Such a reference is refused, so a stamped ``duplicate_of`` is always a record id,
    and an alias of the record itself is caught. *survivor* None means the read found
    no record, pending or archived.
    """
    if survivor is None:
        return (
            f'duplicate_of={duplicate_of!r} on escalation {record_id} names no record '
            'in this store, pending or archived'
        )
    if survivor.id == record_id:
        return f'duplicate_of={duplicate_of!r} on escalation {record_id} names the record itself'
    if survivor.id != duplicate_of:
        return (
            f'duplicate_of={duplicate_of!r} on escalation {record_id} is not a record id: '
            f'it reads record {survivor.id!r}; name that id'
        )
    return None


# The wire code of every refusal for a close that states no resolution_class.
RESOLUTION_CLASS_REQUIRED_CODE: str = 'resolution_class_required'
# Ladder levels whose close must carry a resolution_class
# (plans/instruments-honesty-prd.md decision 8).
CLASS_REQUIRED_LEVELS: frozenset[int] = frozenset({2})


def resolution_class_missing(escalation: Escalation, stamped_class: str | None) -> str | None:
    """Why *escalation* cannot close with *stamped_class*, a missing class, else None."""
    if stamped_class is not None or escalation.level not in CLASS_REQUIRED_LEVELS:
        return None
    return (
        f'escalation {escalation.id}: a level {escalation.level} close must state its '
        'resolution_class; the record is unchanged'
    )


class ResolutionClassRequired(ValueError):
    """A close of a record whose level requires a resolution_class stated none.

    Raised before anything is written; :attr:`code` is the wire code
    ``escalation/src/escalation/server.py::resolve_issue`` answers with, and the
    message names the record, its level and the resolver.
    """

    code = RESOLUTION_CLASS_REQUIRED_CODE

    def __init__(self, reason: str, *, resolved_by: str | None) -> None:
        super().__init__(f'{reason} (resolved_by={resolved_by!r})')


def note_to_file_class_conflict(escalation: Escalation, resolution_class: str | None) -> str | None:
    """Why *escalation* cannot carry *resolution_class* under the note-to-file pairing, else None."""
    if escalation.note_to_file == (resolution_class == NOTE_TO_FILE_CLASS):
        return None
    return (
        f'escalation {escalation.id}: note_to_file={escalation.note_to_file} with '
        f'resolution_class={resolution_class!r}; {NOTE_TO_FILE_CLASS!r} is stamped on a '
        'note_to_file record and on nothing else'
    )
