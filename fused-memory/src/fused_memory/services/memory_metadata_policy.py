"""The Mem0 write-metadata policy that ``services/memory_service.py::MemoryService``'s Mem0 write paths (``add_memory``, ``add_system_record``, ``update_memory``) apply at the service seam, as functions taking their collaborators as arguments."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import overload

from fused_memory.config.schema import MemoryMetadataConfig, TaskmasterConfig
from fused_memory.memory_metadata import (
    PARENT_ID_DEAD_CODE,
    PARENT_ID_UNAVAILABLE_CODE,
    CanonicalUniquenessViolation,
    MemoryMetadataValidationError,
    MetadataViolation,
    check_canonical_routing,
    is_canonical,
    is_valid_topic_slug,
    parent_liveness_violation,
    topic_slug_folded_violation,
    validate_memory_metadata,
)
from fused_memory.models.scope import configured_primary_root
from fused_memory.reconciliation.recon_pool_map import (
    CYCLE_SUMMARY_KIND,
    CYCLE_SUMMARY_STAGE_TO_RECON_POOL,
)
from fused_memory.services.completion_claim_gate import UNVERIFIED_CLAIM_TAG
from fused_memory.services.memory_metadata_census import (
    UnknownKeyStormDetector,
    emit_rejection,
    emit_schema_warnings,
    file_unknown_key_storm_escalation,
)
from fused_memory.topic_slug import derive_topic_slug
from fused_memory.utils.validation import _safe_repr

logger = logging.getLogger(__name__)


# Canonical stage -> recon_pool map for per-cycle reconciliation summaries
# (metadata.kind == 'cycle_summary'), imported above from the leaf module
# reconciliation/recon_pool_map.py (task 2140) so this map and the per-stage
# _STAGE1_CYCLE_SUMMARY_RECON_POOL / _STAGE2_CYCLE_SUMMARY_RECON_POOL
# constants in reconciliation/stages/*.py are literally the same object —
# see recon_pool_map.py for why importing it here doesn't recreate the
# circular import that used to force a duplicated dict.


def infer_recon_pool(meta: dict) -> str | None:
    """Infer the recon_pool tag for a cycle_summary write from metadata.stage.

    Returns None when meta['kind'] != 'cycle_summary' (non-cycle-summary
    writes are never touched) or when meta['stage'] is missing/unknown (the
    pool cannot be inferred; callers must not clobber any caller-supplied
    recon_pool in that case).
    """
    if meta.get('kind') != CYCLE_SUMMARY_KIND:
        return None
    stage = meta.get('stage')
    if not isinstance(stage, str):
        return None
    return CYCLE_SUMMARY_STAGE_TO_RECON_POOL.get(stage)


_REQUIRED_CYCLE_SUMMARY_KEYS: tuple[str, ...] = ('stage', 'run_id')


def missing_cycle_summary_keys(meta: dict) -> list[str]:
    """Return which required keys among _REQUIRED_CYCLE_SUMMARY_KEYS are
    missing/invalid on a cycle_summary write; [] for non-cycle_summary kinds
    (and whenever all required keys are present and valid).

    stage is invalid when absent, non-str, or not a known key in
    CYCLE_SUMMARY_STAGE_TO_RECON_POOL — the same "known stage" check
    infer_recon_pool uses, so there is one source of truth for the stage
    set. run_id is invalid when absent, non-str, or empty/whitespace-only
    (an empty run_id is as useless to the Path-2 triple-filter
    count_memories_by_metadata({kind, run_id, stage}) pre-check as an absent
    one). Order is stable: 'stage' before 'run_id'.
    """
    if meta.get('kind') != CYCLE_SUMMARY_KIND:
        return []

    missing: list[str] = []
    stage = meta.get('stage')
    if not isinstance(stage, str) or stage not in CYCLE_SUMMARY_STAGE_TO_RECON_POOL:
        missing.append('stage')
    run_id = meta.get('run_id')
    if not isinstance(run_id, str) or not run_id.strip():
        missing.append('run_id')
    return missing


def cycle_summary_run_id_backfill(meta: dict, causation_id: str | None) -> str | None:
    """Return a backfill value for a missing/invalid cycle_summary run_id, or
    None when there is nothing to repair (task 2109).

    run_id is LLM-supplied (see the reconciliation stage1/stage2 prompts) and
    empirically gets dropped under prompt-compliance failures. Rather than
    only warning (the task-2094 behavior), repair it server-side from an
    authoritative causation id — mirrors the infer_recon_pool precedent
    (task 2077): derive/repair authoritatively rather than trust the LLM.

    Two candidate sources are checked, in order:
      1. meta['_causation_id'] — set by a direct in-process caller (and the
         literal source the task names).
      2. the causation_id parameter — the production MCP-boundary path:
         server/tools.py::_extract_causation pops '_causation_id' out of the
         metadata dict into this parameter before MemoryService.add_memory
         runs, so on the real reconciliation stage-agent path
         meta['_causation_id'] is always absent and the run_id value lives
         only in this parameter. Checking meta alone would never fire in
         production.

    Returns None (nothing to backfill) when: kind != 'cycle_summary'; run_id
    is already a non-empty string (must not clobber a valid value); or
    neither candidate source is a non-empty string.

    KNOWN LIMITATION (flagged in task 2109 amendment review): the
    causation_id parameter is authoritative BY CONVENTION, not by proof.
    server/tools.py::_extract_causation never actually passes None through —
    when '_causation_id' is absent from metadata it synthesizes a fresh
    str(uuid4()) on the spot (tools.py ~398-399). This function cannot tell
    that call-scoped synthetic UUID apart from a genuine run-scoped
    causation id (reconciliation/harness.py generates run_id the same way,
    via str(uuid4())), so a cycle_summary write that drops BOTH run_id and
    '_causation_id' before reaching the MCP boundary still gets a
    plausible-looking run_id backfilled here — silently suppressing the
    fallback warning that would otherwise flag the fully-dropped case, and
    handing the Path-2 triple-filter count_memories_by_metadata pre-check a
    run_id that will never match any sibling write from the same real run.
    Closing this gap requires _extract_causation to flag whether it
    synthesized (vs. received) the id and, for a synthesized id, skip this
    backfill in favor of the warning — a change to
    fused_memory/server/tools.py, outside this task's locked module scope.
    See TestCycleSummaryRunIdBackfillToolsBoundary in
    tests/test_memory_service.py, which pins today's behavior so this stays
    a tracked, visible follow-up rather than silent debt.
    """
    if meta.get('kind') != CYCLE_SUMMARY_KIND:
        return None
    run_id = meta.get('run_id')
    if isinstance(run_id, str) and run_id.strip():
        return None
    for candidate in (meta.get('_causation_id'), causation_id):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


def normalize_task_id_metadata(meta: dict) -> None:
    """Coerce ``meta['task_id']`` to ``str`` in place, when present and non-None.

    Shared by add_memory, add_system_record, count_memories_by_metadata, and
    get_memories_by_metadata (task 2620 and its amendment rounds, closing
    gaps flagged in the task-2620 review — add_system_record is a parallel
    Mem0-only write path sharing add_memory's exact-match read filters, and
    count_memories_by_metadata/get_memories_by_metadata are the read side of
    those same filters) so every path that can produce or consume a
    task_id-keyed marker gets the same handling: those read filters are
    exact-match, and the project-wide convention is a string task_id
    (recon_ledger's task_id column is TEXT; every reader queries with
    str(task_id)) — an int-typed value written without this coercion
    silently false-negatives against a str-typed query filter, making a
    write invisible to its own gate (e.g. the stage2_suppress
    completion-guard). Coercing at the write boundary closes that gap for
    every future write instead of relying on each LLM-prompt-driven writer
    to remember the convention (task 2620, sibling of task 2454's
    flag_dedup-specific fix).

    On the read side (count_memories_by_metadata/get_memories_by_metadata),
    callers pass their own ``filters`` dict; those two methods copy it
    before calling this helper so the caller's original dict is never
    mutated in place. This direction only protects a caller who queries
    with an int-typed task_id filter (forgetting the str convention)
    against the now-str-normalized data the write side produces — it does
    NOT retroactively make historical int-typed task_id values, or
    anything written by a path that bypasses add_memory/add_system_record,
    matchable. Qdrant's payload filter is type-sensitive, so a str-coerced
    query can only ever match str-typed stored data; reaching legacy
    int-typed rows needs a separate backfill/migration, not read-side
    coercion.

    Assumes a scalar (int/str) task_id, matching today's single-task-id
    write convention on this path. A list/tuple value would str()-coerce to
    a Python repr (e.g. ``'[5040, 5149]'``), not a filter-compatible
    canonical form — unlike ``server/recon_report._canonicalize_task_id_string``'s
    comma-joined-string canonicalization used elsewhere for multi-task dedup
    signatures. No current caller passes a non-scalar task_id on this path;
    if one ever does, canonicalize consistently with that helper instead of
    relying on this bare ``str()`` (task-2620 review, noted as a latent edge
    case rather than a live defect).
    """
    if 'task_id' in meta and meta['task_id'] is not None:
        meta['task_id'] = str(meta['task_id'])


def stamp_unverified_claim(meta: dict, unverified_claim: bool) -> None:
    """Make the completion-claim gate the ONLY writer of ``UNVERIFIED_CLAIM_TAG``.

    The key is server-stamped, like ``category``, so a caller-supplied value
    is discarded rather than trusted: a write can neither forge the tag nor
    persist it as False, and an untagged record carries no key at all.
    Shared by add_memory and add_system_record, the two seams whose metadata
    reaches the validator that lists the key in ``SERVER_STAMPED_KEYS`` and so
    no longer censuses it as unknown (task 4715).
    """
    meta.pop(UNVERIFIED_CLAIM_TAG, None)
    if unverified_claim:
        meta[UNVERIFIED_CLAIM_TAG] = True


def _file_unknown_key_storm_under_primary_root(
    taskmaster: TaskmasterConfig | None,
    *,
    project_id: str,
    agent_id: str | None,
    keys: list[str],
) -> None:
    """File the storm escalation into the registry's primary root
    (``models/scope.py::configured_primary_root``), resolved per crossing.

    Blocking filesystem work end to end, so it runs off the event loop.  With
    no configured ``taskmaster.project_root`` there is no project queue to file
    into; the census lines are already out, so only the escalation is lost.
    """
    project_root = configured_primary_root(taskmaster)
    if not project_root:
        logger.debug(
            'memory_metadata: unknown-key storm from project_id=%r '
            'agent_id=%r but no project_root is configured; not escalating',
            project_id, agent_id,
        )
        return
    file_unknown_key_storm_escalation(
        project_root, project_id=project_id, agent_id=agent_id, keys=keys,
    )


@overload
def fold_fixable_topic(
    topic: str, *, project_id: str, agent_id: str | None
) -> str: ...


@overload
def fold_fixable_topic(
    topic: object, *, project_id: str, agent_id: str | None
) -> object: ...


def fold_fixable_topic(
    topic: object, *, project_id: str, agent_id: str | None
) -> object:
    """Return *topic* folded to its slug when it is a fixable spelling.

    The ONE fold-and-census rule both topic entry points call: the write
    seam (:func:`apply_memory_metadata_validation`) and
    ``server/tools.py::consolidate_memories``.  A fold emits one
    ``topic_slug_folded`` census line.  A valid slug, a non-``str`` and an
    unfoldable ``str`` come back unchanged for validation to judge.
    """
    if not isinstance(topic, str) or is_valid_topic_slug(topic):
        return topic
    slug = derive_topic_slug(topic)
    if slug is None:
        return topic
    emit_schema_warnings(
        [topic_slug_folded_violation(topic, slug)],
        project_id=project_id,
        agent_id=agent_id,
    )
    return slug


async def apply_memory_metadata_validation(
    meta: dict,
    *,
    project_id: str,
    agent_id: str | None,
    config: MemoryMetadataConfig,
    storm_detector: UnknownKeyStormDetector,
    taskmaster: TaskmasterConfig | None,
    parent_lookup: Callable[[str, str], Awaitable[dict | None]],
    reaches_mem0: bool,
    count_canonical: Callable[[str, dict], Awaitable[int]],
    find_canonical: Callable[..., Awaitable[list[dict]]],
    baseline: dict | None = None,
) -> None:
    """Validate the Mem0 metadata vocabulary at the write boundary, in place.

    Task 3195 (leaf β of ``docs/prds/memory-metadata-vocabulary.md``).  The
    third of this module's shared in-place metadata helpers, alongside
    :func:`normalize_task_id_metadata` and
    :func:`apply_cycle_summary_metadata_tagging`, and shared by ALL THREE
    Mem0 write paths — ``add_memory``, ``add_system_record`` and (task 3523)
    ``update_memory`` — for the same reason the task-2222 amendment made the
    cycle-summary tagging shared: PRD D8/§2 pin enforcement at the SERVICE
    seam precisely because ``add_system_record`` is a second write path that
    a tools-layer validator would leak past.  Call sites with drifting
    behaviour would reopen that hole.

    ``update_memory`` is the third such path and reproduced exactly that
    leak until task 3523: a patch could set any ``topic`` spelling or a
    second ``canonical`` for a taken topic without ever reaching this
    function.  D8/§2 enumerated only the two add paths, and that silence
    read as coverage.  If a FOURTH write path appears, it belongs here too —
    the enumeration above is the checkable list.

    Discharges six obligations:

    0. **Fold** a fixable ``topic`` spelling to its slug via
       :func:`fold_fixable_topic`, before every check below (PRD §9 leaf ε,
       3626 ruling E amendment).  On update only a topic the write changed.
    1. **Normalize + shape-check** via ``validate_memory_metadata`` (the only
       in-place mutation is ``supersedes`` scalar→list, PRD D2), plus (task
       3508) ``check_canonical_routing`` — the one shape rule that needs a
       routing fact the pure validator cannot see: ``canonical: True`` on a
       write that will not reach Mem0 is refused.
    2. **Resolve ``parent_id`` LIVENESS** (task 3197, leaf δ) — see below.
    3. **Census** every violation, fatal or not, so warn-mode leaves a trace.
    4. **Reject** — but ONLY when ``enforce`` is on AND at least one
       violation is fatal.  Unknown keys are never fatal, so flipping
       ``enforce`` cannot turn the 1,627-key long tail into an outage.
       Every enforce raise in this seam, here and in obligation 5, is
       immediately preceded by ``memory_metadata_census.py::emit_rejection``,
       so each refused write leaves exactly one ``memory_metadata.rejected``
       line; a new raise site must keep that pairing.
    5. **Re-check ``canonical`` UNIQUENESS** (task 3198, leaf ε) via
       :func:`check_canonical_uniqueness`, which raises its own
       :class:`CanonicalUniquenessViolation`.  It runs AFTER the reject arm
       above: malformed metadata is refused on shape before any live-state
       probe is spent on it.

    ``baseline`` — JUDGE THE DELTA, NEVER THE CORPUS (task 3523).  The two
    add paths CREATE a record, so there is no pre-image: they pass no
    ``baseline`` and every obligation above applies to the whole dict,
    bit-identically to before this parameter existed.  ``update_memory``
    AMENDS one, and passes the record's pre-image custom subset.  When it is
    supplied, obligations 2 through 5 are reduced to what this write actually
    CHANGED — a violation the record already carried (on a key this write
    left alone) is neither re-censused nor re-rejected, the ``parent_id``
    liveness probe fires only for a parent this write ASSERTS, and the
    uniqueness probe fires only for a ``canonical``/``topic`` claim the
    record does not already hold.

    That reduction has THREE implementation sites, not one, because the
    rules reach live state differently.  Obligations 3 and 4 are reduced by
    the ``(key, code)`` subtraction below; obligation 5 by
    :func:`check_canonical_uniqueness`'s guard 3; obligation 2 by its own
    claim-is-NEW gate on the liveness block, because the subtraction
    structurally cannot see liveness codes (the pure validator cannot
    produce them) and would let both survive every patch.  A fourth rule
    that reads live state needs its own gate too — the subtraction will not
    cover it.

    That reduction is not a leniency knob; it is what keeps ``enforce``
    meaning "reject WRITES" instead of quietly becoming "re-validate the
    corpus".  Both PRD §9 leaf ε's 2026-08-04 amendment and
    :func:`check_canonical_uniqueness` state that model in prose, and task
    3626's decision to flip ``enforce`` on is measured against it (~20 → ~19
    false rejections/week).  Validating the full effective dict on every
    patch would silently invalidate that measurement: legacy records are
    known fatal-invalid today (``scripts/sweep_toolcall_xml_leak.py``
    enumerates the classes — unknown ``kind``, malformed ``supersedes``,
    non-bool ``canonical``), so re-tagging exactly those records would start
    failing the moment the flip landed.  ``scripts/retro_stamp_topics.py``
    is the in-repo bulk re-tagger that would hit it: it stamps ``topic``
    onto legacy records through THIS path, one metadata-only patch each.
    (That sweep is cited for the enumeration and for the re-tagging
    exposure, NOT as a caller of this arm — it repairs by delete + re-add
    through ``add_memory`` and pre-checks with ``validate_memory_metadata``
    itself, so it never reaches ``update_memory``.)  Costs one extra PURE
    synchronous
    ``validate_memory_metadata`` call on a shallow copy, and zero I/O; see
    the block comment at the subtraction for the two-halves forgiveness rule
    and its ordering constraints.

    LIVENESS IS HERE, NOT IN THE REGISTRY, on purpose.  Leaf β made
    ``validate_memory_metadata`` a pure synchronous function taking only a
    dict, so it structurally *cannot* perform a store lookup — a boundary
    its docstring states explicitly so a later leaf "cannot accidentally
    grow a second implementation of it in here (INV-5)".  This helper is
    the nearest layer that can reach a store, and it is already the SINGLE
    shared home for both write paths, so putting liveness here gets
    ``add_system_record`` covered by construction.  Only the CODES and the
    message wording stay in the registry, behind
    :func:`~fused_memory.memory_metadata.parent_liveness_violation`, so the
    rule still has exactly one normative home.

    The lookup fires only when ``parent_id`` is PRESENT, already
    shape-valid, *and* (task 3523, when a ``baseline`` is supplied) actually
    ASSERTED by this write: the common write path (no ``parent_id`` at all —
    leaf α measured zero live records carrying one) pays no round-trip, an
    id no store could resolve is never spent on, and a patch that leaves an
    existing ``parent_id`` untouched is answerable for neither the lookup
    nor its verdict.  Liveness ADDS a violation
    rather than opening a second rejection path: because
    ``parent_liveness_violation`` is ``fatal=True``, warn mode censuses and
    proceeds while ``enforce`` rejects, both through the same arms below.

    A lookup that FAILS is a different fact from a parent that is gone, and
    gets its own code (``parent_id_liveness_unavailable``).
    ``Mem0Backend.get_point_by_id`` propagates a Qdrant read-timeout rather
    than collapsing it into ``None`` precisely to preserve that
    distinction; folding both into ``dead_parent_id`` would discard it here
    and tell an operator a live parent is dead.  That code is fatal too, so
    ``enforce`` fails CLOSED on it — INV-3 read literally: an actor that
    cannot corroborate must not act.  The blast radius of failing closed is
    confined to writes that actually carry ``parent_id``, a population leaf
    α measured at zero live records, and only while ``enforce`` is on.

    ``parent_lookup`` is REQUIRED and takes no ``None`` default.  A
    defaultable resolver would let a future third write path construct this
    helper without one and silently skip liveness — reintroducing the exact
    silent-orphan class leaf δ exists to close, and doing it invisibly.

    ``reaches_mem0`` IS THE ROUTING OUTCOME, NOT THE CATEGORY, and is
    REQUIRED — no default, for the same reason as ``parent_lookup`` above.
    "Will this land in Mem0", not "is the category Mem0-primary", because
    ``dual_write=True`` routes a Graphiti-primary category into Mem0 too,
    where ``canonical`` IS stored and IS enforceable.  ``add_memory`` passes
    its own ``write_mem0``; ``add_system_record`` and ``update_memory`` pass
    ``True``, because both always land in Mem0 whatever their ``category``
    tag.

    The enforce flags are read PER CALL off the shared config object rather
    than captured, so a config edit takes effect on the next write.

    Raises :class:`MemoryMetadataValidationError` when enforcing.  Everything
    else here — the census line, the storm detector, the escalation filing —
    is strictly best-effort and structurally cannot raise, because it runs on
    the live memory write path where a raise would fail the write because the
    *complaint about* the write failed.

    ASYNC ON PURPOSE — do not re-inline the escalation hop.  Validation,
    census and detection are pure CPU and stay inline, but
    ``file_unknown_key_storm_escalation`` does blocking filesystem I/O
    (``EscalationQueue`` construction, a queue-directory scan, a durable
    fsync-flushed write), and so does resolving the root it files into, which
    is why ``taskmaster`` is passed unresolved and resolved only inside the
    hop, on a crossing.  Called directly from these coroutines it would run
    that I/O ON the event loop and stall every other concurrent memory write
    for its duration.  The ported precedent
    (``middleware/candidate_key_escalation``) is invoked from a synchronous
    SQLite-migration path, so its never-raises contract transfers but its
    sync-context assumption does not.  ``asyncio.to_thread`` is awaited rather
    than fire-and-forgotten so the call can never outlive the write or be
    dropped by task GC; it yields the loop, which is the property that
    matters.
    """
    if 'topic' in meta and (baseline is None or baseline.get('topic') != meta['topic']):
        meta['topic'] = fold_fixable_topic(
            meta['topic'], project_id=project_id, agent_id=agent_id
        )
    violations = validate_memory_metadata(meta)

    # parent_id LIVENESS (leaf δ). Gated on the SHAPE check having passed —
    # `validate_memory_metadata` emits `invalid_parent_id_shape` under the
    # same key, so any parent_id-keyed violation means the id is malformed
    # and no store could resolve it in that spelling.
    #
    # ALSO gated on the parent_id claim being NEW (task 3523), mirroring
    # `check_canonical_uniqueness`'s guard 3 in shape and for the same
    # reason. Liveness is the ONE rule the (key, code) subtraction below
    # structurally cannot delta-scope: the baseline set is built by the PURE
    # `validate_memory_metadata`, which cannot produce `dead_parent_id` or
    # `parent_id_liveness_unavailable`, so those codes would survive the
    # subtraction on EVERY patch — including one that never mentions
    # parent_id. A record whose parent was later deleted would then become
    # permanently un-patchable under `enforce` (and census a `dead_parent_id`
    # line per patch under the shipped warn mode), which is exactly the
    # "`enforce` re-validates the corpus" failure the delta rule exists to
    # prevent. So the scoping happens HERE, at the source, instead.
    #
    # Fail-CLOSED is preserved for every write that ASSERTS a parent: a new
    # or CHANGED parent_id still pays the round-trip and still rejects under
    # `enforce`. Only an untouched pre-existing one is forgiven — the same
    # value-unchanged half the shape rules use below. Compared raw rather
    # than against the normalized copy because `validate_memory_metadata`'s
    # only in-place mutation is `supersedes`; `parent_id` is never rewritten.
    if (
        'parent_id' in meta
        and (baseline is None or baseline.get('parent_id') != meta['parent_id'])
        and not any(v.key == 'parent_id' for v in violations)
    ):
        try:
            parent = await parent_lookup(project_id, meta['parent_id'])
        except Exception as exc:
            # `Exception`, never `BaseException`: CancelledError,
            # KeyboardInterrupt and SystemExit must keep propagating, per
            # the repo's cancellation convention.
            #
            # The exception TYPE is logged so the raw backend cause is
            # degraded, not discarded — the census code says only "could
            # not be checked", and an operator debugging a burst of
            # `parent_id_liveness_unavailable` needs something to correlate
            # against.
            logger.warning(
                'memory_metadata: parent_id liveness lookup failed for '
                'project_id=%r parent_id=%r: %s: %s',
                project_id, meta['parent_id'], type(exc).__name__, exc,
            )
            liveness_code = PARENT_ID_UNAVAILABLE_CODE
        else:
            liveness_code = None if parent is not None else PARENT_ID_DEAD_CODE
        if liveness_code is not None:
            violations.append(
                parent_liveness_violation(meta['parent_id'], code=liveness_code)
            )

    # DELTA SCOPING (task 3523) — judge what this write CHANGED, never the
    # record at rest.  Supplied only by `update_memory`, which is amending an
    # existing record; the two add paths create one and so have no pre-image,
    # pass no baseline, and are bit-identical to before.
    #
    # Reducing the set here, ONCE, is what makes the rule uniform: all three
    # arms below — census, storm detector, enforce-reject — then operate on
    # NEW violations only.  Re-censusing a pre-existing violation on every
    # patch would inflate the census stream the task-3626 flip is measured
    # from and trip false unknown-key storms off a long tail that was already
    # counted; re-rejecting one would quietly restate `enforce` from "rejects
    # WRITES" to "re-validates the corpus", which is the model both
    # `check_canonical_uniqueness`'s docstring and PRD §9 leaf ε's
    # 2026-08-04 amendment state and measure against.
    #
    # AFTER the liveness block on purpose: that block gates its round-trip on
    # `parent_id` carrying no shape violation, so subtracting first would let
    # a pre-existing `invalid_parent_id_shape` spend a lookup on an id no
    # store could resolve and then census `dead_parent_id` for it — blaming
    # the wrong rule, which leaf δ explicitly forbids.
    #
    # THIS SUBTRACTION DOES NOT DELTA-SCOPE LIVENESS, and cannot: `already`
    # comes from the PURE `validate_memory_metadata`, which structurally
    # cannot emit `dead_parent_id` / `parent_id_liveness_unavailable`, so
    # `(v.key, v.code) not in already` is unconditionally True for both and
    # they would survive every patch. Liveness is delta-scoped at its SOURCE
    # instead — see the claim-is-NEW gate on the block above. Do not "unify"
    # the two by deleting that gate and relying on this list comprehension:
    # it would silently reinstate corpus re-validation for exactly one rule.
    #
    # Forgiven only when BOTH halves hold: the baseline already carried this
    # (key, code) AND the write left that key's value alone.  (key, code)
    # alone is not enough — swapping one bad slug for a DIFFERENT bad slug
    # repeats the pair while being entirely this write's doing, and would
    # earn a free pass.  "Judge what the write CHANGED" is about the KEY's
    # value, not about which rule happens to fire.
    #
    # Compared against the NORMALIZED baseline copy, not the raw pre-image:
    # `validate_memory_metadata` mutates in place, so a record whose stored
    # `supersedes` is a legacy scalar would otherwise read as "changed" on
    # every patch that never mentioned it.
    #
    # One extra PURE synchronous call on a shallow COPY, and zero I/O.
    if baseline is not None:
        _unset = object()
        before = dict(baseline)
        already = {
            (v.key, v.code)
            for v in validate_memory_metadata(before)
        }
        violations = [
            v for v in violations
            if (v.key, v.code) not in already
            or meta.get(v.key, _unset) != before.get(v.key, _unset)
        ]

    # Extended IMMEDIATELY BEFORE the `if violations:` block below, and that
    # placement is load-bearing (task 3508): folding the routing rule into the
    # SAME list gives it census emission and the `enforce and any(v.fatal)`
    # rejection — which precedes the write-ahead Mem0 intent and every backend
    # call — with zero new machinery.
    #
    # AFTER the delta subtraction on purpose: the subtraction scopes only
    # codes the PURE validator can emit about the record at rest, whereas
    # this rule is a fact about THIS write's routing.  The only caller that
    # supplies a baseline (`update_memory`) passes `reaches_mem0=True`, under
    # which the rule cannot fire, so delta-scoping it would be moot.
    violations += check_canonical_routing(meta, reaches_mem0=reaches_mem0)
    # NOTE: this is `if violations:`, not an early `return` — the canonical
    # uniqueness re-check below must still run for metadata that is
    # perfectly well-formed, which is the overwhelmingly common case for a
    # canonical write.  An early return here would make the whole check
    # dead code that still looked wired up.
    if violations:
        emit_schema_warnings(violations, project_id=project_id, agent_id=agent_id)

        unknown_keys = [v.key for v in violations if v.code == 'unknown_key']
        if unknown_keys and storm_detector.record(project_id, agent_id, unknown_keys):
            await asyncio.to_thread(
                _file_unknown_key_storm_under_primary_root,
                taskmaster,
                project_id=project_id,
                agent_id=agent_id,
                keys=unknown_keys,
            )

        if config.enforce and any(v.fatal for v in violations):
            fatal = [v for v in violations if v.fatal]
            emit_rejection(
                [v.code for v in fatal], project_id=project_id, agent_id=agent_id
            )
            raise MemoryMetadataValidationError(fatal)

    await check_canonical_uniqueness(
        meta,
        project_id=project_id,
        agent_id=agent_id,
        config=config,
        reaches_mem0=reaches_mem0,
        count_canonical=count_canonical,
        find_canonical=find_canonical,
        baseline=baseline,
    )


#: Returned as the incumbent id when the count says an incumbent exists but
#: the follow-up scroll comes back empty (a concurrent delete between the two
#: round-trips).  A structured rejection with an unresolvable id beats an
#: IndexError on the live write path.
_CANONICAL_INCUMBENT_UNKNOWN = '<unknown>'


async def check_canonical_uniqueness(
    meta: dict,
    *,
    project_id: str,
    agent_id: str | None,
    config: MemoryMetadataConfig,
    reaches_mem0: bool,
    count_canonical: Callable[[str, dict], Awaitable[int]],
    find_canonical: Callable[..., Awaitable[list[dict]]],
    baseline: dict | None = None,
) -> None:
    """Enforce <=1 canonical memory per ``(project, topic)`` (PRD V1, INV-3).

    The live half of ``canonical``.  It lives HERE rather than in
    :func:`~fused_memory.memory_metadata.validate_memory_metadata` because
    it needs store state, and that validator is pure by construction — the
    shape half (``canonical_without_topic``) stays there.

    Collaborators are injected as bound callables rather than as ``self``,
    matching how this seam already takes ``storm_detector``/``config``: the
    module-level helper stays decoupled from ``MemoryService`` and trivially
    stubbable.

    SCOPE — THE INVARIANT HOLDS FOR ALL SIX CATEGORIES ONCE ``enforce`` IS
    ON, NOT TODAY (task 3508; supersedes the 3198 amendment, whose text
    said the scope limit was permanent and is now wrong).  Both probes are
    still Mem0/Qdrant payload filters, and this seam still runs BEFORE the
    ``write_graphiti``/``write_mem0`` branching so no write path can bypass
    the vocabulary rules.  What changed is what happens to a canonical
    write that will not reach Mem0: the seam now REFUSES it
    (``check_canonical_routing`` → ``canonical_on_non_mem0_write``, fatal)
    instead of admitting it, so either the write lands in Mem0 and this
    probe checks uniqueness exactly as before, or the assertion never
    happens — at zero new I/O.

    BUT THAT REFUSAL IS WARN-MODE-FIRST, behind the same
    ``memory_metadata.enforce`` flag as every sibling check, and the flag
    SHIPS OFF.  Under the default a doomed canonical write is censused and
    still proceeds, its marker discarded exactly as before: the mechanism
    is in place, the closure is not yet live, and the only live-fleet
    change is one extra census line.  Do not read the paragraph above as
    describing today's fleet.  Task 3626 is the gate for the flip.

    THE PREDICATE IS ``reaches_mem0``, NOT CATEGORY MEMBERSHIP — and that
    is the hazard the superseded text correctly identified, preserved
    rather than lost.  ``dual_write=True`` routes a Graphiti-primary
    category into Mem0 too, where ``canonical`` genuinely IS stored and IS
    enforceable; keying on category would be wrong exactly when it
    mattered.  Keying on the routing OUTCOME is what lets the probe be
    skipped safely: the old always-probe rule was a conservative PROXY for
    "dual_write might route this into Mem0", and ``reaches_mem0`` measures
    that condition exactly instead of approximating it.
    ``test_dual_write_canonical_is_rejected_when_a_mem0_twin_exists`` pins
    the dual_write direction specifically so a later reader cannot
    "simplify" this to ``resolved_category in MEM0_PRIMARY``.

    WHY A GRAPHITI-SIDE COUNT WAS REJECTED RATHER THAN DEFERRED — do not
    fake one here.  On the Graphiti path the metadata is DISCARDED, not
    merely uncounted, and there is no filtered count to issue against it
    even if it were kept.  The measurement (graphiti_core 0.28.2) is
    single-homed rather than restated: see
    :func:`~fused_memory.memory_metadata.check_canonical_routing`'s
    docstring for the discard finding, and the leaf-ε section of
    ``docs/prds/memory-metadata-vocabulary.md`` for the four findings that
    make a Graphiti-side count a PRD-sized change rather than a leaf.

    PROBE FAILURE (3198 amendment).  Both probes talk to Qdrant and
    ``Mem0Backend.count_by_metadata`` propagates a read timeout by
    contract, so the probe can fail for reasons that have nothing to do
    with the write.  Explicitly decided, not incidental:

    * a failure is ALWAYS censused, under ``code``
      ``canonical_uniqueness_check_unavailable`` — degradation is loud, and
      an operator can grep the same census stream they already watch;
    * ``enforce = False`` (the shipped default) → the write PROCEEDS.  Warn
      mode's whole contract is "census the violation and let the write
      through"; failing a valid write because the *complaint machinery* was
      unavailable would be strictly worse than the duplicate it is trying to
      prevent, and would contradict this seam's promise that everything but
      the enforce-raise is best-effort;
    * ``enforce = True`` → FAIL CLOSED: one ``memory_metadata.rejected``
      line is emitted and the original backend error is re-raised.  An operator who turned enforcement on asked for the
      invariant to hold; admitting an unverifiable canonical would be the
      silent fail-soft the house norm forbids.  The error surfaces as
      itself (bare ``raise``, traceback intact) rather than being dressed up
      as a :class:`CanonicalUniquenessViolation`, because "the store was
      unreachable" and "a duplicate exists" are different facts and a caller
      must be able to tell them apart.

    Ordering and guards are load-bearing — the ORDINARY write path must
    issue ZERO extra round-trips:

    1. not an asserted canonical → return.  Every non-canonical write, i.e.
       almost all of them, stops here having done no I/O.
    2. ``topic`` missing or not slug-valid → return.  The shape violation
       was already reported by the pure validator, and we must never build
       a query on a malformed key (``count_by_metadata`` also rejects an
       empty filter).
    3. *baseline* supplied and the effective ``(canonical, topic)`` claim
       EQUALS the baseline's → return (task 3523).  This write asserts no
       claim the record does not already hold, so there is nothing new to
       check, and ε's contracted zero-extra-round-trips property must hold
       for a no-op too.  Only ``update_memory`` supplies a baseline; the two
       add paths pass none, keep this guard inert, and so keep today's exact
       guard order and round-trip count.

       THIS IS WHAT MAKES SELF-INCUMBENCY STRUCTURALLY IMPOSSIBLE — do not
       "fix" it later by adding an ``exclude_id``.  The probe now runs only
       when the record is ACQUIRING a claim, and a record that does not yet
       hold the claim in the store cannot appear in the store-side count.
       An ``exclude_id`` would instead cost an extra round-trip on every
       canonical patch, need ``limit=2`` to filter self out of the scroll,
       add a parameter to both injected collaborators, and risk
       over-excluding a genuine duplicate — while STILL needing this guard
       to avoid probing on a no-op.

       Compared as a PAIR, not on ``canonical`` alone: a canonical record
       re-homed from topic T to topic U changes no ``canonical`` value but
       is acquiring a claim at U, where it genuinely is not the incumbent.
       The held claim is read through ``is_canonical``, so a non-bool
       pre-image (int ``1`` or ``1.0``) is not a held claim and is probed.
    4. the write will not reach Mem0 → return (task 3508).  The seam already
       censused — and under ``enforce`` refused — it as
       ``canonical_on_non_mem0_write``; the probe could only ever count 0.
    5. count == 0 → return.  The happy path pays exactly one exact Qdrant
       count and never scrolls.
    6. otherwise resolve the incumbent's id and reject.

    WHY COUNT THEN SCROLL: V1 contract-fixes ``count_memories_by_metadata``
    as the INV-3 mechanism, but also requires the error to name the existing
    canonical's id — which an ``int`` structurally cannot carry.  Counting
    first honours both, and confines the second round-trip to a path that is
    already failing the write, where its cost is irrelevant.

    WHY THE EXISTING ``enforce`` FLAG AND NOT A NEW ONE: measured, not
    assumed.  When this was written the live ``dark_factory`` corpus held
    exactly ONE ``canonical: true`` record, and its ``topic`` was
    ``eval_worktree_plan_tools_missing`` — snake_case, which fails
    ``TOPIC_SLUG_RE``.  Enforcing uniqueness on day one over a topic key
    whose own live values still only warn would be the census-refuted-premise
    outage the warn default exists to prevent, and would make uniqueness the
    single fatal check that ignores the flag every sibling check honours.

    THAT SPECIFIC HAZARD IS NOW CLEARED, AND θ WAS NOT ACTUALLY THE GATE
    (measured 2026-08-04).  Two corrections to the paragraph above, both
    recorded because the original wording sent a reader to the wrong check:

    * ``retro_stamp_topics.py`` has now been RUN (``--apply``), and the
      residual records outside its id-bounded manifest were normalized too,
      so ``legacy_topic_spelling_remains`` is empty and every live
      ``canonical: true`` topic conforms in BOTH projects.  Note the trap
      this sentence used to set: task 3201 was ``done`` for months meaning
      the SCRIPT had landed, while the sweep had never been applied
      (``stamped_total: 0``).  "Has θ landed?" is the wrong question —
      re-run the script and read ``legacy_topic_spelling_remains``.
    * θ was necessary bookkeeping but nearly irrelevant to blast radius.
      ``enforce`` rejects WRITES and never re-validates the corpus, so
      normalizing records at rest moved the measured false-rejection rate
      by ~1/week (~20 → ~19).  Rejections came from NEW writes by writers
      who had never been told the rule — and leaf ι (task 3202) has now
      told SOME of them.  Read the coverage precisely before flipping
      anything; "ι landed" is the same wrong question θ set above.

      COVERED by ι: ``orchestrator.agents.roles`` splices
      ``METADATA_VOCABULARY_INSTRUCTIONS`` onto ``_MEMORY_INSTRUCTIONS``,
      reaching the five memory-writing agent roles (architect, implementer,
      debugger, deep_reviewer, simple_task), plus the two interactive
      surfaces ``CLAUDE.md`` and ``.claude/commands/memory.md``.

      NOT COVERED by ι — and this is the one that matters: the
      reconciliation STAGE prompts.  ``reconciliation/prompts/stage1.py``
      still says nothing about slugs, kebab-case or ``topic``, and Stage 1's
      ``recon-stage-memory_consolidator`` is the writer the PRD measured as
      the TOP source of rejections in BOTH projects
      (``docs/prds/memory-metadata-vocabulary.md``, the 2026-08-04
      amendment).  It is unattended, so a hard reject there is silent.

      What the pin actually guarantees is likewise narrower than "the
      vocabulary agrees with this registry".
      ``fused-memory/tests/test_metadata_vocabulary_prompt_pinning.py``
      relates the prose to this module on exactly two axes: the five
      ``RESERVED_VOCABULARY_KEYS`` names each have a documented line, and
      the quoted slug cap resolves to ``TOPIC_SLUG_MAX_LEN``.  The prose's
      kebab-case DESCRIPTION is not pinned to ``TOPIC_SLUG_RE`` — no test
      would fail if the regex changed shape and the prose did not.

      So 3626 must do one of two things before flipping ``enforce``, not
      assume ι discharged the precondition: extend the vocabulary section to
      the stage prompts (``prompts/stage1.py`` first), or re-measure the
      rejection rate PER WRITER and confirm the uncovered stages are not
      still generating it.  Either way the empirical question stands —
      whether the measured false-rejection rate ACTUALLY fell for the
      writers that WERE told.  Re-measure it; do not assume it did.

    STILL TRUE AFTER TASK 3523, and deliberately so.  Wiring this seam into
    ``update_memory`` added a third write path, but its enforcement is
    DELTA-scoped: a patch is judged only on the violations and claims it
    introduces, so amending a record never re-validates what that record
    already carried.  Had it been full-dict instead, every patch of a legacy
    record would have become a rejection under ``enforce`` and the ~19/week
    figure above — the number 3626 flips against — would have silently
    stopped describing the system.  Guard 3 is the uniqueness half of that
    rule; see :func:`apply_memory_metadata_validation`'s ``baseline`` for
    the shape half.

    Task 3626 is the gate that re-measures and decides the flip; it carries
    the full model and the re-measurement recipes.  Do not flip from this
    docstring alone.

    RESIDUAL — this check is inherently TOCTOU-windowed: two concurrent
    first-canonical writes for one topic can both observe 0 and both
    succeed.  The PRD specifies no locking and Qdrant has no unique
    constraint, so the window is stated plainly rather than papered over
    with an implication of atomicity.  ``pick_survivor``
    (``fused-memory/scripts/audit_duplicate_memories.py``) remains the
    after-the-fact backstop that resolves a duplicate pair.  Do NOT add
    locking here — that would be an unreviewed scope expansion.
    """
    if not is_canonical(meta):
        return

    topic = meta.get('topic')
    if not isinstance(topic, str) or not is_valid_topic_slug(topic):
        return

    # Guard 3 (task 3523) — no NEW claim, no probe.  See the numbered list in
    # the docstring: this is what makes the record's own presence in the
    # store irrelevant, so no `exclude_id` is needed anywhere below.
    if (
        baseline is not None
        and is_canonical(baseline)
        and baseline.get('topic') == topic
    ):
        return

    # Guard 4 (task 3508) — this write cannot land in Mem0, so the probe could
    # only ever count 0.  Skipping it saves the round-trip and keeps a probe
    # failure from censusing `canonical_uniqueness_check_unavailable` for a
    # write the seam has already censused as `canonical_on_non_mem0_write`.
    if not reaches_mem0:
        return

    filters = {'topic': topic, 'canonical': True}

    def _census(code: str, message: str) -> None:
        """Emit one uniqueness census line.

        Routed through the SAME ``emit_schema_warnings`` path the shape
        violations use, so every code this check can produce is
        grep-anchored in the one census format operators already know
        (V1: "grep-anchored, never renamed").
        """
        emit_schema_warnings(
            [MetadataViolation(key='canonical', code=code, message=message, fatal=True)],
            project_id=project_id,
            agent_id=agent_id,
        )

    try:
        if await count_canonical(project_id, filters) == 0:
            return
        records = await find_canonical(project_id, filters, limit=1)
    except Exception as exc:
        # The PROBE failed, not the write — a Qdrant timeout/outage, which
        # `count_by_metadata` propagates by contract.  Always censused
        # (degradation is loud); fail-open under the shipped warn default
        # because failing a valid write when only the complaint machinery
        # broke is worse than the duplicate it guards against; fail-closed
        # under `enforce` because an unverifiable canonical must not be
        # admitted silently.  Re-raised bare so the caller sees the real
        # backend error rather than a CanonicalUniquenessViolation that
        # would assert a duplicate we never actually observed.  Full
        # reasoning under PROBE FAILURE in the docstring.
        _census(
            'canonical_uniqueness_check_unavailable',
            f'could not verify <=1 canonical per (project, topic) for '
            f'project_id={project_id!r} topic={topic!r}: '
            f'{type(exc).__name__}: {exc}',
        )
        if config.enforce:
            emit_rejection(
                ['canonical_uniqueness_check_unavailable'],
                project_id=project_id,
                agent_id=agent_id,
            )
            raise
        return

    incumbent_id = (
        records[0].get('id', _CANONICAL_INCUMBENT_UNKNOWN)
        if records
        else _CANONICAL_INCUMBENT_UNKNOWN
    )
    error = CanonicalUniquenessViolation(
        project_id=project_id, topic=topic, incumbent_id=incumbent_id
    )

    # Censused in BOTH modes, so an enforce-mode duplicate leaves the same
    # census line a warn-mode one does; warn mode then lets the write proceed.
    _census('canonical_uniqueness_violation', str(error))

    # `config.enforce` is read PER CALL off the shared config object, never
    # captured, so a config edit takes effect on the next write — the same
    # note this seam already makes about the shape-check enforce flag.
    if config.enforce:
        emit_rejection(
            ['canonical_uniqueness_violation'],
            project_id=project_id,
            agent_id=agent_id,
        )
        raise error


def strip_recon_pool_from_non_cycle_summary(
    meta: dict,
    *,
    project_id: str,
    agent_id: str | None,
) -> None:
    """Enforce "a Mem0 record carries recon_pool only if kind == cycle_summary"
    (task 3239) by popping a caller-supplied recon_pool from any other write,
    with one WARNING so the prompt-compliance failure behind it stays visible.

    Keys on the key's presence, not its value: an unhashable LLM-supplied
    value cannot raise, and a list value (which Qdrant would still match
    element-wise against the pool filter) is stripped too.
    """
    if meta.get('kind') == CYCLE_SUMMARY_KIND or 'recon_pool' not in meta:
        return
    stripped = meta.pop('recon_pool')
    logger.warning(
        'MemoryService: stripped caller-supplied recon_pool=%s from a '
        'non-cycle_summary write (kind=%s, agent_id=%s) — recon_pool is '
        'server-stamped on kind=cycle_summary writes only, and a stray tag '
        'would join a reconciliation trim pool',
        _safe_repr(stripped), _safe_repr(meta.get('kind')), agent_id,
        extra={
            'project_id': project_id,
            'agent_id': agent_id,
            'kind': meta.get('kind'),
            'caller_recon_pool': stripped,
        },
    )


def apply_cycle_summary_metadata_tagging(
    meta: dict,
    causation_id: str | None,
    *,
    project_id: str,
    agent_id: str | None,
) -> None:
    """Apply server-side cycle_summary metadata tagging to ``meta`` in place.

    Shared by add_memory and add_system_record (task 2222 amendment) so
    every write path that can carry a cycle_summary payload gets the same
    authoritative treatment: recon_pool auto-tag from metadata.stage (task
    2077) — the pool-cap trim
    (reconciliation/summary_pool.py::enforce_summary_pool_cap) enumerates on
    recon_pool together with kind, while
    fused-memory/scripts/prune_recon_cycle_summaries.py keys on kind and
    stage; run_id auto-backfill from the causation id (task 2109) — run_id
    drives the Path-2 triple-filter verification pre-check; and a WARNING
    for whatever remains missing/invalid after the backfill (task
    2094/2109), so an untagged or unverifiable cycle_summary write is
    observable instead of silently piling up unbounded or dropping out of
    the Path-2 pre-check. A write whose kind is not cycle_summary is left
    untouched EXCEPT that a caller-supplied recon_pool is stripped, with one
    WARNING (task 3239, :func:`strip_recon_pool_from_non_cycle_summary`).
    """
    strip_recon_pool_from_non_cycle_summary(
        meta, project_id=project_id, agent_id=agent_id,
    )

    inferred_recon_pool = infer_recon_pool(meta)
    if inferred_recon_pool is not None:
        meta['recon_pool'] = inferred_recon_pool

    backfilled_run_id = cycle_summary_run_id_backfill(meta, causation_id)
    if backfilled_run_id is not None:
        meta['run_id'] = backfilled_run_id

    missing_keys = missing_cycle_summary_keys(meta)
    if missing_keys:
        logger.warning(
            'MemoryService: cycle_summary write missing required '
            'metadata key(s) %s — stage drives recon_pool (pool-cap trim); '
            'run_id drives the Path-2 triple-filter verification pre-check',
            missing_keys,
            extra={
                'project_id': project_id,
                'stage': meta.get('stage'),
                'run_id': meta.get('run_id'),
                'caller_recon_pool': meta.get('recon_pool'),
                'causation_id': causation_id,
                'missing_cycle_summary_keys': missing_keys,
            },
        )
