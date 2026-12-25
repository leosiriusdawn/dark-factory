"""Deterministic-task-kind guard (α).

Validates and injects ``task_kind`` at the fused-memory ``submit_task``
boundary, blocking ill-formed deterministic task submissions with a clear
diagnostic before any persistence happens. This module also owns the
``update_task`` scoping rule, :func:`judge_update_write`: whenever a write's
delta touches a key this guard reads, the metadata it would leave behind is
judged clause by clause, the first violation reading a key the delta touches is
refused, and violations reading only untouched keys are returned as legacy and
let through. There the script is stat'ed only when the delta touches
``task_kind`` or ``before_done``.

## Contract (PRD §4 decisions 1-3, §11.1; §5 decisions 1,7,8; boundary
scenarios B10, B11)

A ``submit_task`` call is rejected (returns a structured error dict, whose
``error_type`` is ``'ValidationError'`` except for invariant 4b) when any of
these invariants is violated:

1. ``task_kind`` not in ``{'normal', 'deterministic'}`` — enum reject.
2. ``task_kind='deterministic'`` ∧ ``before_done is None`` ∧ ``not
   always_escalates`` — ill-formed no-op: a deterministic task must run an
   action or always escalate.
3. ``task_kind='normal'`` ∧ ``before_done is not None`` — before_done is only
   valid on deterministic tasks.
4. When ``before_done`` is present on a deterministic task: must be a dict;
   ``script`` required string that resolves UNDER ``project_root`` — or, when
   ``script_root='factory'``, under the dark-factory root
   (``shared.repo_paths.resolve_dark_factory_root``) — exists, and is
   executable (``os.access X_OK``); ``cwd`` (when present) must be a string;
   ``timeout_secs`` required positive int; ``kind`` (when present) must be
   one of ``{'deploy', 'predicate'}``; ``script_root`` (when present) must
   be one of ``{'project', 'factory'}``, and ``'factory'`` requires
   ``kind='predicate'``. An unresolvable dark-factory root is a rejection.
4b. ``before_done``'s key set is closed to ``BeforeDone``'s declared fields.
   An unknown key is refused with ``error_type='UnsupportedTaskMetadata'``,
   naming the running capabilities, so a client meeting an older server
   learns of the skew (PRD ``plans/completion-driven-triggers-prd.md`` C2).
5. ``metadata.milestone``, when present, must match the shared ``Milestone``
   model (``mode='dated'`` with a parseable ``at``, or ``mode='delayed'``
   with a positive int ``after_secs``). Checked by presence alone — this
   invariant is orthogonal to ``task_kind`` and applies on both
   ``'normal'`` and ``'deterministic'`` tasks.
6. When ``before_done.kind == 'predicate'``: a set ``target_unit`` is
   forbidden (a predicate has no unit to verify), and top-level
   ``always_escalates=True`` is forbidden (predicate escalation is
   conditional on the script's exit code, not unconditional).
   ``kind='deploy'`` (the default) behaviour is unaffected by this rule.
7. ``metadata.recurrence``, when present, must be a well-formed chain link on
   a well-formed CARRIER (task 4676; PRD
   ``docs/prds/recurring-deterministic-tasks.md`` contract C-1, decision
   R-D4). Two halves: the SHAPE is delegated to the shared ``Recurrence``
   model (kebab-case ``key``, ``interval_secs > 0``, optional ``minted_from``
   task id), and the CARRIER must be ``task_kind='deterministic'`` ∧
   ``before_done.kind == 'predicate'`` ∧ ``metadata.milestone`` with
   ``mode='dated'``. Recurrence on a deploy-kind deterministic task is
   rejected as deliberately UNRULED, not merely unimplemented (PRD "Out of
   scope"): a recurring chain of act-then-done deploys has no agreed
   semantics for what re-running the action means.
8. ``before_done.recheck_secs``, when present, declares that the predicate may
   answer "not yet" (exit 75) and re-arm (PRD
   ``plans/completion-driven-triggers-prd.md`` C1). Both halves are delegated:
   the shape (a strict int >= ``RECHECK_SECS_MIN``) and the kind half
   (``kind='predicate'``) to the shared ``BeforeDone`` model, and the
   milestone half (a ``mode='dated'`` milestone, whose ``at`` the re-arm
   advances) to ``recheck_secs_milestone_conflict``.
9. ``metadata.trigger_chain``, when present, must match the shared
   ``TriggerChain`` model on a carrier its role allows (PRD
   ``plans/completion-driven-triggers-prd.md`` C2).

``inject_task_kind`` normalises the metadata dict and sets
``metadata.task_kind`` so it is persisted alongside ``before_done`` /
``always_escalates`` by the existing metadata persistence path.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path
from typing import Any, assert_never, get_args

from pydantic import ValidationError
from shared.before_done_paths import (
    CwdRefused,
    FactoryRootUnresolved,
    ScriptMissing,
    ScriptNotExecutable,
    ScriptRefused,
    ScriptRootRefused,
    require_runnable_script,
    resolve_before_done_paths,
)
from shared.repo_paths import DARK_FACTORY_ROOT_ENV, resolve_dark_factory_root
from shared.task_metadata import (
    RECHECK_SECS_MIN,
    TASK_METADATA_CAPABILITIES,
    TRIGGER_CHAIN_KEY,
    BeforeDone,
    Milestone,
    Recurrence,
    TriggerChain,
    TriggerChainRole,
    TriggerChainSkill,
    recheck_secs_milestone_conflict,
)

from fused_memory.middleware.metadata_dict import extract_metadata_dict, raw_metadata_dict

__all__ = [
    'DETERMINISTIC_ROUTING_HINT',
    'GUARDED_METADATA_KEYS',
    'SCRIPT_STAT_KEYS',
    'GuardViolation',
    'WriteVerdict',
    'deterministic_task_error',
    'deterministic_task_violations',
    'inject_task_kind',
    'judge_update_write',
]

DETERMINISTIC_ROUTING_HINT = (
    "This is likely task_kind='deterministic' work, which has no commit "
    'requirement: point metadata.before_done at a committed script for a '
    'scripted action, or set metadata.always_escalates=True for a human gate. '
    'If a code deliverable really is intended, declare at least one '
    'committable path in metadata.files.'
)

_VALID_KINDS: frozenset[str] = frozenset({'normal', 'deterministic'})

# Mirrors shared.task_metadata.BeforeDone.kind's Literal['deploy', 'predicate']
# (default 'deploy'). Validated here too so an unrecognized kind is rejected
# at the submit_task boundary with a targeted diagnostic, rather than
# silently falling through as deploy-like and only surfacing later — if at
# all — as a less-targeted warning at the (enforce=False, warn-only) write
# boundary.
_VALID_BEFORE_DONE_KINDS: frozenset[str] = frozenset({'deploy', 'predicate'})


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _validation_error(message: str, *, hint: str | None = None) -> dict[str, Any]:
    """Return a structured ValidationError dict naming the violated invariant."""
    err: dict[str, Any] = {
        'error': message,
        'error_type': 'ValidationError',
    }
    if hint is not None:
        err['hint'] = hint
    return err


def _unsupported_before_done_keys_error(before_done: dict[str, Any]) -> dict[str, Any] | None:
    """Refuse a before_done key this server's ``BeforeDone`` does not declare."""
    unknown = sorted(set(before_done) - set(BeforeDone.model_fields))
    if not unknown:
        return None
    capabilities = sorted(TASK_METADATA_CAPABILITIES)
    return {
        'error': (
            f'before_done carries keys this server does not support: {unknown}. '
            f'Supported before_done keys: {sorted(BeforeDone.model_fields)}. '
            f'Running task-metadata capabilities: {capabilities}.'
        ),
        'error_type': 'UnsupportedTaskMetadata',
        'unsupported_keys': unknown,
        'task_metadata_capabilities': capabilities,
        'hint': (
            'Drop the key, or use the form your recipe names for a server without it '
            '(skills/_shared/filing-the-trigger-chain.md §2 falls back to the interim form).'
        ),
    }


def _validate_milestone(milestone: Any) -> dict[str, Any] | None:
    """Validate metadata.milestone by delegating to the shared Milestone model.

    Returns a ValidationError dict on failure, or None when valid. Delegates
    to :class:`shared.task_metadata.Milestone` (the single valid-shape
    authority for milestone's mode='dated'/'delayed' iff rules) rather than
    re-implementing its checks here, so guard and persistence-layer semantics
    can never drift. ``TypeError`` is caught alongside ``ValidationError`` to
    cover non-mapping milestone values (e.g. a bare string or list) that
    can't be splatted into the model's keyword arguments.
    """
    try:
        Milestone(**milestone)
    except (ValidationError, TypeError) as exc:
        return _validation_error(
            f'metadata.milestone is invalid: {exc}',
            hint=(
                "A milestone must be {'mode': 'dated', 'at': '<ISO-8601 datetime>'} "
                "or {'mode': 'delayed', 'after_secs': <positive int>}."
            ),
        )
    return None


def _validate_recheck_secs_shape(before_done: dict[str, Any]) -> dict[str, Any] | None:
    """Validate a declared before_done.recheck_secs against ``BeforeDone``, its shared home.

    Returns a ValidationError dict on failure, or None when valid or absent.
    ``BeforeDone`` is consulted only when ``recheck_secs`` is present, so a
    recheck-free submission is judged exactly as before. Reads only *before_done*.
    """
    if before_done.get('recheck_secs') is None:
        return None
    try:
        BeforeDone(**before_done)
    except (ValidationError, TypeError) as exc:
        return _validation_error(
            f'metadata.before_done is invalid: {exc}',
            hint=(
                f'recheck_secs must be an int >= {RECHECK_SECS_MIN} on a '
                "kind='predicate' action; drop it if the predicate never answers 'not yet'."
            ),
        )
    return None


def _recheck_secs_milestone_error(before_done: Any, milestone: Any) -> dict[str, Any] | None:
    """A declared before_done.recheck_secs needs a dated milestone (``recheck_secs_milestone_conflict``).

    Returns a ValidationError dict on failure, or None when *before_done* is not a dict, carries
    no ``recheck_secs``, or the milestone is dated. Needs no well-formed ``before_done``, so it
    is judged even behind another ``before_done`` violation.
    """
    if not isinstance(before_done, dict) or before_done.get('recheck_secs') is None:
        return None
    conflict = recheck_secs_milestone_conflict(milestone)
    if conflict is not None:
        return _validation_error(
            conflict,
            hint=(
                "Add 'milestone': {'mode': 'dated', 'at': '<ISO-8601 first check>'}, "
                'or drop recheck_secs.'
            ),
        )
    return None


def _validate_recurrence(
    recurrence: Any,
    *,
    task_kind: str,
    before_done: Any,
    milestone: Any,
) -> dict[str, Any] | None:
    """Validate metadata.recurrence — shape + carrier contract (task 4676).

    Contract C-1 of PRD ``docs/prds/recurring-deterministic-tasks.md``.
    The sole caller is :func:`deterministic_task_error`, at submit and at
    ``update_task`` (on the merged result), and nothing here persists
    anything — a violation returns a structured error and the write never lands.

    Returns a ValidationError dict on failure, or None when valid.

    Responsibility is split with the shared model. The SHAPE lives in
    :class:`shared.task_metadata.Recurrence` — delegated to here rather than
    re-implemented, exactly as milestone delegates to ``Milestone``, so guard
    and persistence-layer semantics can never drift; that registration also
    enforces the shape at the ``update_task``/write boundary under
    ``enforce=True``, which this guard never sees. The cross-field CARRIER
    clauses are guard-only, because they read ``task_kind``, ``before_done``
    and ``milestone`` TOGETHER — a relation ``Recurrence`` alone cannot see.

    The carrier clauses hold at both boundaries: ``update_task`` refuses a
    write whose delta touches a key this clause reads (``recurrence``,
    ``task_kind``, ``before_done``, ``milestone``) when the result breaks it,
    so an update cannot flip ``before_done.kind`` to ``'deploy'``, delete the
    milestone, or attach ``recurrence`` to a normal task, whatever other
    invariant the stored row already breaks.

    ``TypeError`` is caught alongside ``ValidationError`` for the same reason
    as milestone's: a bare string or list value cannot be splatted into the
    model's keyword arguments.
    """
    try:
        Recurrence(**recurrence)
    except (ValidationError, TypeError) as exc:
        return _validation_error(
            f'metadata.recurrence is invalid: {exc}',
            hint=(
                "A recurrence must be {'key': '<kebab-case chain id>', "
                "'interval_secs': <positive int>} (plus an optional "
                "'minted_from' task id, absent on the seed link)."
            ),
        )

    # Carrier clause 1: task_kind.
    if task_kind != 'deterministic':
        return _validation_error(
            f"metadata.recurrence requires task_kind='deterministic' "
            f'(got task_kind={task_kind!r}).',
            hint=(
                "A recurring job is a chain of deterministic PREDICATE tasks. "
                "Either set task_kind='deterministic' with a "
                "'before_done': {'kind': 'predicate', ...}, or remove "
                "'recurrence' from metadata."
            ),
        )

    # Carrier clause 2: before_done must be a PREDICATE action. The isinstance
    # half is defence-in-depth (invariant 4 already guarantees a dict when
    # before_done is not None) and simultaneously covers the pure-gate case
    # where before_done is None.
    if not isinstance(before_done, dict):
        return _validation_error(
            'metadata.recurrence requires a before_done action with '
            "kind='predicate', but this task has no before_done (a pure "
            'escalation gate is not a chain link — there is nothing to '
            're-run on the next tick).',
            hint=(
                "Add 'before_done': {'kind': 'predicate', 'script': '<path>', "
                "'timeout_secs': <n>}, or remove 'recurrence' from metadata."
            ),
        )
    # The shared BeforeDone.kind default is 'deploy', so an OMITTED kind must
    # be reported (and rejected) as the deploy it actually is — not slip
    # through because the key is merely absent.
    effective_kind = before_done.get('kind') or 'deploy'
    if effective_kind != 'predicate':
        return _validation_error(
            f"metadata.recurrence requires before_done.kind='predicate' "
            f'(got {effective_kind!r}).',
            hint=(
                'Recurrence on a deploy-kind deterministic task is not merely '
                'unimplemented — it is deliberately UNRULED, and therefore '
                'forbidden UNTIL it is separately ruled on (PRD '
                'docs/prds/recurring-deterministic-tasks.md, "Out of scope"): '
                'a recurring chain of act-then-done deploys has no agreed '
                'semantics for what re-running the action means. Use '
                "kind='predicate', or remove 'recurrence' from metadata."
            ),
        )

    # Carrier clause 3: a DATED milestone. Milestone's own shape is already
    # validated by deterministic_task_error before this runs, so this clause
    # only has to discriminate the mode.
    if not isinstance(milestone, dict) or milestone.get('mode') != 'dated':
        return _validation_error(
            "metadata.recurrence requires a metadata.milestone with "
            "mode='dated' (the chain link's fire time).",
            hint=(
                'A chain link is withheld until its fire time by the existing '
                'milestone scheduler gate, and only a dated milestone carries '
                "the 'at' the mint advances by interval_secs — a delayed "
                'anchor has no fire time to advance from. Add '
                "'milestone': {'mode': 'dated', 'at': '<ISO-8601 datetime>'}, "
                "or remove 'recurrence' from metadata."
            ),
        )

    return None


def _alternatives(vocabulary: Any) -> str:
    return '|'.join(repr(value) for value in get_args(vocabulary))


_TRIGGER_CHAIN_SHAPE_HINT = (
    f"A trigger_chain must be {{'role': {_alternatives(TriggerChainRole)}, "
    f"'skill': {_alternatives(TriggerChainSkill)} (the bare skill name, no leading "
    "slash), 'run_id': '<skill>-…', 'superseded_by': <run_id>|None}."
)


def _validate_trigger_chain(
    trigger_chain: Any,
    *,
    task_kind: str,
    before_done: Any,
    always_escalates: Any,
    carries_finding_run: bool,
) -> dict[str, Any] | None:
    """Validate metadata.trigger_chain — shape + carrier rules (PRD C2).

    The shape is delegated to :class:`shared.task_metadata.TriggerChain`; the
    carrier clauses read the rest of the metadata, as
    :func:`_validate_recurrence`'s do.
    """
    try:
        chain = TriggerChain(**trigger_chain)
    except (ValidationError, TypeError) as exc:
        return _validation_error(
            f'metadata.trigger_chain is invalid: {exc}', hint=_TRIGGER_CHAIN_SHAPE_HINT
        )
    role = chain.role
    if task_kind != 'deterministic':
        return _validation_error(
            f"metadata.trigger_chain role {role!r} requires task_kind='deterministic' "
            f'(got task_kind={task_kind!r}).',
            hint="Set task_kind='deterministic', or remove 'trigger_chain' from metadata.",
        )
    if carries_finding_run:
        return _validation_error(
            f'metadata.trigger_chain role {role!r} must not carry x_finding_run: a '
            "chain task must never count toward its own run's measure.",
            hint="Remove 'x_finding_run' from the chain task's metadata.",
        )
    match role:
        case 'completion_gate':
            return _completion_gate_carrier_error(before_done)
        case 'human_gate':
            return _human_gate_carrier_error(before_done, always_escalates)
        case _:
            assert_never(role)


def _completion_gate_carrier_error(before_done: Any) -> dict[str, Any] | None:
    # The dated-milestone clause is invariant 8's, through recheck_secs_milestone_conflict.
    if not isinstance(before_done, dict):
        return _validation_error(
            "metadata.trigger_chain role 'completion_gate' requires a before_done "
            "predicate, but this task has no before_done.",
            hint=(
                "Add 'before_done': {'kind': 'predicate', 'script': '<path>', "
                "'timeout_secs': <n>, 'recheck_secs': <n>} on a dated milestone."
            ),
        )
    effective_kind = before_done.get('kind') or 'deploy'
    if effective_kind != 'predicate':
        return _validation_error(
            "metadata.trigger_chain role 'completion_gate' requires "
            f"before_done.kind='predicate' (got {effective_kind!r}).",
            hint="A completion gate checks the run's measure: set kind='predicate'.",
        )
    if before_done.get('recheck_secs') is None:
        return _validation_error(
            "metadata.trigger_chain role 'completion_gate' requires before_done.recheck_secs.",
            hint=(
                'A completion gate answers "not yet" until the run completes: declare '
                "'recheck_secs' (e.g. 86400) on its predicate."
            ),
        )
    return None


def _human_gate_carrier_error(before_done: Any, always_escalates: Any) -> dict[str, Any] | None:
    if always_escalates is True and before_done is None:
        return None
    return _validation_error(
        "metadata.trigger_chain role 'human_gate' requires always_escalates=True and no "
        f'before_done (got always_escalates={always_escalates!r}, before_done '
        f'{"absent" if before_done is None else "present"}).',
        hint=(
            "A human gate is a pure escalation gate: set 'always_escalates': True and "
            "remove 'before_done'. Its milestone is optional."
        ),
    )


# ---------------------------------------------------------------------------
# Public guard functions
# ---------------------------------------------------------------------------


# Every metadata key deterministic_task_error reads. Its body reads metadata only through a
# projection onto this set, so a key missing here is invisible to the guard rather than
# silently unguarded at update_task, which re-runs the guard when a delta touches one of these.
GUARDED_METADATA_KEYS: frozenset[str] = frozenset({
    'task_kind', 'before_done', 'always_escalates', 'milestone', 'recurrence',
    TRIGGER_CHAIN_KEY, 'x_finding_run',
})
# The keys whose change re-stats the before_done script.
SCRIPT_STAT_KEYS: frozenset[str] = frozenset({'task_kind', 'before_done'})


def _guarded_projection(metadata: str | dict[str, Any] | None) -> dict[str, Any] | None:
    """*metadata* narrowed to :data:`GUARDED_METADATA_KEYS`, or None when it is not a JSON object."""
    raw = extract_metadata_dict(metadata, source='deterministic_task_guard')
    return None if raw is None else {key: raw[key] for key in GUARDED_METADATA_KEYS if key in raw}


@dataclasses.dataclass(frozen=True)
class GuardViolation:
    """One deterministic-task invariant a metadata blob breaks.

    *clause* names the invariant; *reads* is every metadata key its verdict depends on, so a
    write that changes none of them cannot have changed this verdict.
    """

    clause: str
    reads: frozenset[str]
    error: dict[str, Any]


@dataclasses.dataclass(frozen=True)
class WriteVerdict:
    """What :func:`judge_update_write` rules on one ``update_task`` write.

    *refusal* is the guard's error this write answers for, or None when it may land; *legacy*
    is every violation of the result that reads no key the write touches.
    """

    refusal: dict[str, Any] | None
    legacy: tuple[GuardViolation, ...]


def judge_update_write(
    merged: dict[str, Any],
    touched: frozenset[str] | None,
    project_root: str,
    *,
    stat_script: bool,
) -> WriteVerdict:
    """The deterministic guard's ruling on an ``update_task`` write that leaves *merged* behind.

    *touched* None means the write states the whole result (a ``replace`` write, or a stored
    blob that is not an object, which keeps nothing), so the guard's first refusal is its own.
    Otherwise *touched* is the delta's keys and every violation of *merged* is judged on its
    own: one reading a touched key is this write's, and the first such is the refusal. One
    reading none of them has the inputs the stored row has, so it is legacy state from before
    a rule (such as an unknown ``before_done`` key) and must not lock every later write; it is
    returned in *legacy* and the write goes through. This is the backend floor's
    ``incoming_keys`` scoping (tasks 2401/5281), per clause. May stat the script; logs nothing.
    """
    task_kind = merged.get('task_kind', 'normal')
    if touched is None:
        return WriteVerdict(
            deterministic_task_error(task_kind, merged, project_root, stat_script=stat_script), (),
        )
    violations = deterministic_task_violations(task_kind, merged, project_root, stat_script=stat_script)
    refusal = next((v.error for v in violations if not v.reads.isdisjoint(touched)), None)
    return WriteVerdict(refusal, tuple(v for v in violations if v.reads.isdisjoint(touched)))


def deterministic_task_error(
    task_kind: str,
    metadata: str | dict[str, Any] | None,
    project_root: str,
    *,
    factory_root_resolver: Callable[[], Path | None] = resolve_dark_factory_root,
    stat_script: bool = True,
) -> dict[str, Any] | None:
    """Validate the deterministic-task-kind invariants.

    Returns a structured error dict (``{'error': ..., 'error_type':
    'ValidationError', ...}``, or ``'UnsupportedTaskMetadata'`` for invariant
    4b) when any invariant is violated, or ``None`` when the submission is
    valid. The dict is the first of :func:`deterministic_task_violations`.

    Args:
        task_kind: The caller-supplied kind string ('normal' or 'deterministic').
        metadata: Task metadata (dict, JSON string, or None).
        project_root: Absolute path to the project root (already normalised by
            the tools.py wrapper before this function is called).
        factory_root_resolver: Locates the dark-factory root for a
            ``script_root='factory'`` script; consulted only for those.
        stat_script: False skips only the check that ``before_done.script``
            exists and is executable.

    Unreadable metadata (not a JSON object) is refused, never discarded.
    """
    violations = deterministic_task_violations(
        task_kind, metadata, project_root,
        factory_root_resolver=factory_root_resolver, stat_script=stat_script,
    )
    return violations[0].error if violations else None


def deterministic_task_violations(
    task_kind: str,
    metadata: str | dict[str, Any] | None,
    project_root: str,
    *,
    factory_root_resolver: Callable[[], Path | None] = resolve_dark_factory_root,
    stat_script: bool = True,
) -> list[GuardViolation]:
    """Every invariant :func:`deterministic_task_error` checks that *metadata* breaks, in its order.

    Each clause is judged on its own, so a violation behind an earlier one is still reported,
    an invalid ``task_kind`` included. Unreadable metadata ends judging, since no clause has
    anything to read. The recheck clause's shape half runs only on a ``before_done`` that
    passed invariant 4, since it splats that payload into ``BeforeDone``; its milestone half
    runs on any dict ``before_done`` carrying ``recheck_secs``. Arguments as
    :func:`deterministic_task_error`.
    """
    violations: list[GuardViolation] = []

    def note(clause: str, reads: set[str] | frozenset[str], err: dict[str, Any] | None) -> bool:
        if err is not None:
            violations.append(GuardViolation(clause, frozenset(reads), err))
        return err is None

    # Invariant 1: enum
    if task_kind not in _VALID_KINDS:
        valid_list = ', '.join(repr(k) for k in sorted(_VALID_KINDS))
        note('task_kind', {'task_kind'}, _validation_error(
            f"task_kind={task_kind!r} is not valid; must be one of {valid_list}.",
            hint=(
                "Use task_kind='normal' (default) for ordinary tasks or "
                "task_kind='deterministic' for tasks with a pre-done action "
                "(before_done) or a mandatory escalation gate (always_escalates)."
            ),
        ))

    meta = _guarded_projection(metadata)
    if meta is None:
        note('not_an_object', GUARDED_METADATA_KEYS, _validation_error(
            'metadata is not a JSON object, so no task metadata invariant can be checked.',
            hint='Send metadata as a JSON object (a dict, or a JSON string that encodes one).',
        ))
        return violations

    before_done = meta.get('before_done')
    # Use identity check (is True) rather than bool() so that non-bool truthy values
    # (e.g. always_escalates='false', always_escalates=1) do NOT satisfy the gate.
    # bool('false') == True, which would silently accept the opposite of the caller's intent.
    always_escalates = meta.get('always_escalates', False)

    # metadata.milestone is orthogonal to task_kind (allowed on BOTH 'normal' and
    # 'deterministic' tasks) — validated by presence alone, independent of the
    # task_kind branches below (PRD §5 dec 1).
    milestone = meta.get('milestone')
    if milestone is not None:
        note('milestone', {'milestone'}, _validate_milestone(milestone))

    # Invariant 2: deterministic no-op
    if task_kind == 'deterministic' and before_done is None and always_escalates is not True:
        note('no_op', {'task_kind', 'before_done', 'always_escalates'}, _validation_error(
            "ill-formed no-op: a deterministic task must run an action "
            "(before_done) or always escalate (always_escalates=True).",
            hint=(
                "Supply 'before_done': {'script': '<path>', 'timeout_secs': <n>} "
                "and/or set 'always_escalates': True in metadata."
            ),
        ))

    # Invariant 3: before_done on a normal task
    if task_kind == 'normal' and before_done is not None:
        note('before_done_on_normal', {'task_kind', 'before_done'}, _validation_error(
            "before_done is only valid on deterministic tasks "
            "(task_kind='deterministic').",
            hint=(
                "Either set task_kind='deterministic' to enable the before_done "
                "action, or remove before_done from metadata."
            ),
        ))

    # Invariant 3b: always_escalates on a normal task (mirrors the before_done rule)
    if task_kind == 'normal' and always_escalates is True:
        note('always_escalates_on_normal', {'task_kind', 'always_escalates'}, _validation_error(
            "always_escalates is only valid on deterministic tasks "
            "(task_kind='deterministic').",
            hint=(
                "Either set task_kind='deterministic' to enable the always_escalates "
                "gate, or remove always_escalates from metadata."
            ),
        ))

    # Invariant 4: before_done structural + filesystem checks (only when present).
    # task_kind is among its reads because a task_kind change re-stats the script.
    if before_done is not None:
        well_formed = note('before_done', {'task_kind', 'before_done', 'always_escalates'}, _validate_before_done(
            before_done,
            project_root,
            always_escalates=always_escalates,
            factory_root_resolver=factory_root_resolver,
            stat_script=stat_script,
        ))
        if well_formed:
            note('recheck_secs', {'before_done'}, _validate_recheck_secs_shape(before_done))
        note(
            'recheck_secs_milestone', {'before_done', 'milestone'},
            _recheck_secs_milestone_error(before_done, milestone),
        )

    # Invariant 5 (PRD recurring-deterministic-tasks C-1, task 4676):
    # metadata.recurrence carrier contract. Deliberately after invariant 4, so a bad
    # script path is still reported first; its carrier clauses check before_done is a
    # dict before reading its kind.
    recurrence = meta.get('recurrence')
    if recurrence is not None:
        note('recurrence', {'recurrence', 'task_kind', 'before_done', 'milestone'}, _validate_recurrence(
            recurrence,
            task_kind=task_kind,
            before_done=before_done,
            milestone=milestone,
        ))

    # Invariant 9 (PRD completion-driven-triggers C2): last, for the reason
    # given for recurrence above.
    trigger_chain = meta.get(TRIGGER_CHAIN_KEY)
    if trigger_chain is not None:
        note(
            'trigger_chain',
            {TRIGGER_CHAIN_KEY, 'task_kind', 'before_done', 'always_escalates', 'x_finding_run'},
            _validate_trigger_chain(
                trigger_chain,
                task_kind=task_kind,
                before_done=before_done,
                always_escalates=always_escalates,
                carries_finding_run='x_finding_run' in meta,
            ),
        )

    return violations


def _validate_before_done(
    before_done: Any,
    project_root: str,
    *,
    always_escalates: bool = False,
    factory_root_resolver: Callable[[], Path | None] = resolve_dark_factory_root,
    stat_script: bool = True,
) -> dict[str, Any] | None:
    """Validate the before_done payload structurally and against the filesystem.

    Returns a ValidationError dict on failure, or None when valid.

    Args:
        before_done: The before_done payload to validate.
        project_root: Absolute path to the project root.
        always_escalates: The already-computed top-level metadata.always_escalates
            value — needed here (rather than re-derived) to enforce the
            kind='predicate' prohibition on always_escalates=True below.
        factory_root_resolver: Locates the dark-factory root for a
            ``script_root='factory'`` script; consulted only for those.
        stat_script: False skips only the script's existence and executable check.
    """
    # Must be a dict
    if not isinstance(before_done, dict):
        return _validation_error(
            f"before_done must be an object (dict), got {type(before_done).__name__!r}.",
            hint="Supply before_done as a JSON object: {'script': '<path>', 'timeout_secs': <n>}.",
        )

    err = _unsupported_before_done_keys_error(before_done)
    if err is not None:
        return err

    # kind: optional enum (absent -> 'deploy', mirroring the shared BeforeDone
    # model's default). Checked early, like the task_kind enum check above,
    # so a typo'd kind (e.g. 'gate') is rejected here instead of silently
    # falling through as if it were 'deploy'.
    kind = before_done.get('kind')
    if kind is not None and kind not in _VALID_BEFORE_DONE_KINDS:
        valid_list = ', '.join(repr(k) for k in sorted(_VALID_BEFORE_DONE_KINDS))
        return _validation_error(
            f"before_done.kind={kind!r} is not valid; must be one of {valid_list}.",
            hint="Omit 'kind' (defaults to 'deploy'), or set it to 'deploy' or 'predicate'.",
        )

    try:
        paths = resolve_before_done_paths(
            before_done, Path(project_root).resolve(), factory_root_resolver,
        )
    except ScriptRefused as exc:
        return _validation_error(
            str(exc),
            hint="Set 'script' to a relative path of an executable file under project_root.",
        )
    except CwdRefused as exc:
        return _validation_error(
            str(exc),
            hint=(
                "Omit 'cwd' to run the script from project_root, or set it to a "
                'directory path; a relative cwd joins project_root.'
            ),
        )
    except ScriptRootRefused as exc:
        return _validation_error(
            str(exc),
            hint=(
                "Omit 'script_root' to resolve the script under project_root, or set "
                "script_root='factory' together with kind='predicate'."
            ),
        )
    except FactoryRootUnresolved as exc:
        return _validation_error(
            str(exc),
            hint=(
                f'Set {DARK_FACTORY_ROOT_ENV} for the fused-memory process to the '
                "dark-factory checkout, or use script_root='project'."
            ),
        )
    script_base = paths.script_base.resolve()
    err = _validate_script_under(
        before_done['script'], paths.script, script_base, paths.script_root.base_name,
        stat_script=stat_script,
    )
    if err is not None:
        return err

    # timeout_secs: required positive int
    timeout_secs = before_done.get('timeout_secs')
    if not isinstance(timeout_secs, int) or isinstance(timeout_secs, bool) or timeout_secs <= 0:
        return _validation_error(
            "before_done.timeout_secs is required and must be a positive integer "
            f"(got {timeout_secs!r}).",
            hint=(
                "Set 'timeout_secs' to a positive integer (e.g. 60). "
                "The runner kills the script and escalates on timeout."
            ),
        )

    # kind='predicate' prohibitions (PRD §5 dec 7,8). kind='deploy' (the
    # default, including an omitted 'kind' key) is left byte-identical —
    # these checks are additive and only fire for an explicit predicate.
    if kind == 'predicate':
        if before_done.get('target_unit') is not None:
            return _validation_error(
                "before_done.target_unit is forbidden when before_done.kind="
                "'predicate' — a predicate has no unit to verify.",
                hint="Remove 'target_unit' from before_done, or use kind='deploy'.",
            )
        if always_escalates is True:
            return _validation_error(
                "always_escalates=True is forbidden when before_done.kind="
                "'predicate' — predicate escalation is conditional on the "
                "script's exit code, not unconditional.",
                hint=(
                    "Remove 'always_escalates' (or set it False) for a predicate "
                    "before_done; the runner escalates only when the script exits "
                    "non-zero."
                ),
            )

    return None


def _validate_script_under(
    script: str, script_path: Path, base: Path, where: str, *, stat_script: bool = True,
) -> dict[str, Any] | None:
    """Containment, existence and executable checks for the resolved *script_path* under *base*.

    *script* is the submitted value the diagnostics quote; *where* names *base*.
    *stat_script* False skips the existence and executable checks.
    """
    resolved_script = script_path.resolve()

    # Path containment: reject ../ escapes
    try:
        resolved_script.relative_to(base)
    except ValueError:
        return _validation_error(
            f"before_done.script {script!r} resolves outside {where} — "
            "path traversal is not allowed.",
            hint=f"Use a path relative to {where} without leading '../' segments.",
        )

    if not stat_script:
        return None
    try:
        require_runnable_script(resolved_script)
    except ScriptMissing:
        return _validation_error(
            f"before_done.script {script!r} does not exist under {where}.",
            hint=f"Expected an executable file at: {resolved_script}",
        )
    except ScriptNotExecutable:
        return _validation_error(
            f"before_done.script {script!r} exists but is not executable "
            "(os.X_OK check failed).",
            hint=f"Run: chmod +x {resolved_script}",
        )

    return None


def inject_task_kind(
    metadata: str | dict[str, Any] | None,
    task_kind: str,
) -> dict[str, Any]:
    """Return a metadata dict with ``task_kind`` set to *task_kind*.

    Resolves *metadata* through
    :func:`fused_memory.middleware.metadata_dict.raw_metadata_dict` (so
    unreadable metadata becomes an empty dict and is logged), then
    shallow-copies it and sets ``metadata['task_kind']``. The caller's object
    is never mutated, and the result is always a plain dict ready for JSON
    serialisation.

    Args:
        metadata: Incoming task metadata (dict, JSON string, or None).
        task_kind: The validated kind string to persist ('normal' or
            'deterministic').
    """
    meta = dict(raw_metadata_dict(metadata, source='deterministic_task_guard'))
    meta['task_kind'] = task_kind
    return meta
