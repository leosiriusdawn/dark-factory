# Memory-level shared-citation guard — decision record

**Status:** normative for task 5151 (esc-3796-1 clause (e)). This document
states what clause (e) means operationally: which findings count as LIVE,
which count as OTHER, and what the guard does when it cannot tell. The code
that applies it is
`fused-memory/src/fused_memory/reconciliation/shared_citation_guard.py`
(the pure core: reading the corpus) and
`fused-memory/src/fused_memory/server/finding_citation_gate.py::FindingCitationGate`
(the decision: refuse, dangle or exempt), which `server/tools.py` wires into
each retirement seam. Their docstrings point here rather than
re-interpreting the ruling.

## 1. The ruling, verbatim

Leo's esc-3796-1 ruling, clause (e):

> (e) A SHARED-CITATION GUARD is mandatory: retire a memory only when no
> other live finding cites it. 2,888 of 6,330 cited memories (45.6%) are
> cited by more than one finding, max 43. The task-level fan-out everyone
> reaches for is NOT the hazard (1 finding in 181, 0.55%) — the hazard is one
> hop further out, at the memory level.

This guard is the MEMORY level. It complements, and never replaces,
`server/tools.py::_citation_repoint_gate`, which guards the task-metadata
level the ruling says is not the hazard.

## 2. The corpus

A finding's citations live in the reconciliation journal's
`runs.stage_reports` blob (`data/reconciliation/reconciliation.db`), under
`<stage>.items_flagged[].cited_memories`. It is the only durable home of a
closed run's findings.

Re-measured read-only on 2026-10-03:

| Quantity | Value |
|---|---|
| runs | 29,081 (completed 28,044, failed 615, interrupted 422; 0 rolled_back or circuit_breaker) |
| findings with non-empty `cited_memories` | 9,296 |
| distinct cited mem0 ids | 8,086 |
| multi-cited ids | 3,584 |
| max citers of one memory | 43 (`0537dbec-f74a-4430-bd39-9e719a361ac8`, the ruling's own maximum) |
| `stage_reports LIKE '%<id>%'` for that memory | 14 rows, 0.10–0.13 s warm, 0.44 s cold |
| the same filter with `project_id='dark_factory'` | 0 rows |

So the scan is cross-project (a project-scoped scan misses the whole
hazard) and unbounded (a `LIMIT` could fill with prose-only matches and hide
the one real citer). The `LIKE` hit is a superset, never the authority: each
matching row's findings are walked and decided precisely.

Each scan is a full table scan that holds the journal's connection lock, so
journal writers queue behind it. A set of records is therefore read in ONE
scan (`ReconciliationJournal.find_runs_citing_any`, OR'd `LIKE` terms,
chunked well below SQLite's parameter limit): the cascade pre-flight and
`consolidate_memories`' step-(3) pre-flight each pay one read for the whole
set. Only `consolidate_memories`' step-(3b) re-check reads per id, because
there freshness is the point.

## 3. LIVE

A finding citation is **live** iff the finding's `cited_memories` holds a
mem0 entry matching the memory id case-insensitively
(`citation_repair.py::is_citation_of`) **and** the finding carries no truthy
`superseded_by`.

`superseded_by` is written by task 4653 (`server/recon_report.py::_Finding`)
and read by `reconciliation/harness.py::_finding_is_live_actionable` as "this
claim was already refuted by the run that filed it". Retraction
(`recon_report.delete_finding`, in-run only) and citation repair
(`citation_repair` rewrites `cited_memories` in place) remove the id, so both
are covered by its absence.

Rejected arms, each measured on 2026-10-03:

- **`resolution_status`** co-occurs with `cited_memories` on 0 of 9,296
  citing findings. It lives on uncited Stage 1/2 items as free-form LLM
  strings; keying on it would be dead code and a meaningful-string parser.
- **`citation_failures`**: a `memory_not_found` failure is already dropped
  from `cited_memories` (0 of 22 overlap), so the arm is redundant there. A
  `verification_error` failure is KEPT in `cited_memories` by
  `citation_verifier.py::verify_cited_memories`, so treating it as not live
  would un-protect a memory that is still cited.
- **Run status** (`rolled_back`, `circuit_breaker`): 0 rows and no writer in
  the tree. `failed` (615) and `interrupted` (422) runs persisted their
  findings as real claims. Run status is carried in each citer as evidence
  and never gates.

## 4. OTHER

The ruling says "no **other** live finding". OTHER is every live citer
**except** the findings the retirement names in `motivating_finding_ids` —
the findings whose recommendation the retirement carries out. Without this
exclusion the finding that recommends a retirement vetoes it: measured on
the live journal, integrity_check finding `15327e28-…` cites `aa40ba14-…`
and its `suggested_action` reads "Delete Mem0 memory aa40ba14-…".

- **Named by `finding_id` alone.** All 9,294 finding ids on citing findings
  are distinct lowercase uuid4s minted by `server/recon_report.py`'s
  `add_finding`, and none appears in more than one run, so a run id adds no
  identifying power. Each name must be a full UUID (a truncated name would
  silently exempt nothing and read like a fix); matching is
  case-insensitive; a name that matches no citer is inert.
- **Id-less findings always block.** 2 of 9,296 citing findings carry no
  `finding_id`. They cannot be named, so they are always OTHER.
- **No automatic detection.** The exemption is never inferred:
  - `flag_type` cannot tell the doomed id from the survivor:
    `memory_duplicate` finding `f4e9a7ca-…` cites the KEPT
    `bb899ebb`/`757071b3`, not the doomed ids, so exempting by flag type
    would un-protect the survivors;
  - 2,218 of 9,296 citing findings carry no `flag_type` at all;
  - deciding from `suggested_action` prose would be an ad-hoc parser that
    fails silently toward permitting an irreversible delete.

Every citer carries its `suggested_action` verbatim as evidence for the
caller's judgement of which listed finding motivates the retirement; no code
reads it. An exemption is reported to the caller and logged at INFO at the
commit point, separately from any dangle.

`shared_citation_guard.py::split_motivating_citers` is the one home of this
rule, and is closure-free so callers below the tool layer apply it too.

## 5. The override

`delete_memory`'s `metadata={'allow_dangling_citations': True}` dangles the
OTHER citers knowingly. It is for a deliberate drop of a memory whose citing
findings the caller has judged obsolete, never the remedy for a
self-motivated citer (name it instead) and never a default across a run of
refusals. An override is logged at WARNING at the commit point and every
stranded finding is named in the result. `consolidate_memories` offers no
override.

## 6. Fail-closed

When the journal read raises, the retirement is refused with
`SharedCitationScanFailed`. An unknown citation state is not "no citers": a
refused delete retries next cycle, while a permitted one is irreversible. No
flag bypasses it.

The same holds for a row that cannot be read. When a run mentions the id
inside a shape no citation can be read from (an undecodable `stage_reports`
blob, a blob that is not an object, a non-list `items_flagged`, or a non-list
`cited_memories`), the read raises `UnreadableFindingCitation` and the
retirement is refused the same way. Shapes that cannot be a findings report
(a non-dict stage value such as a bare `_error` entry, a non-dict finding)
are skipped, as is an unreadable shape that does not mention the id: it
cannot hold this memory's citation.

## 7. Scope

This guard covers the tool-layer retirement seams: `delete_memory`'s
single-record path, its cascade pre-flight (every record in the cascade set,
enumerated whenever either citation gate applies), and
`consolidate_memories`' step-(3) pre-flight (whole refusal) and step-(3b)
per-id late re-check. It applies only to `store='mem0'` and only where the
server was built with a reconciliation journal (`server/main.py`).

The reconciliation paths that call `memory_service.delete_memory` directly,
below the tool layer, are task 5154's; they call
`scan_finding_citations` and `split_motivating_citers` from the pure core.
