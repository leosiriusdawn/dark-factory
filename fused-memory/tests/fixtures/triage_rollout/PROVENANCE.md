# Provenance — `triage_rollout` fixtures

`observations.json` is what fused-memory's `search` tool answers after a live
write-triage veto filed a warning beside an earlier record. The orchestrator's
prompts are rendered from it, so the two packages are tested against the same
bytes (PRD `plans/write-triage-shadow-prd.md`, leaf ι, the Reference ↔ reader
row).

## The rule

> **If a test that reads these bytes fails, the fused-memory/orchestrator seam
> has drifted.** Re-record the fixture from the producer (below) and fix the
> **consumer**. Do **NOT** edit the fixture to make a test pass.

## `observations.json`

One JSON object mapping each scenario name to the `search` reply for it.

| | |
|---|---|
| **Grounding** | **Real path, from the write on.** Each note was filed by `add_memory` on a live FULL epoch: the live writer asked the candidate, its veto passed with an extension, and the standalone was stored with its server-made reference. The journal's related-note index, `fused-memory/src/fused_memory/server/related_notes.py::RelatedNotes`' hydration and digest checks, and the search decoration are all production code. |
| **Substituted** | Mem0 at the backend seam (`fused-memory/tests/_triage_observer_fixtures.py::ShadowMem0`, which mints the ids and stamps `created_at`), the judge's and the candidate's model answers, and the clock. Each scenario scores exactly the hits it names. |
| **Producing and pinning test** | `fused-memory/tests/test_triage_rollout_boundaries.py::test_the_recorded_observations_are_what_the_handlers_answer` regenerates every scenario with `recorded_scenarios` and prints the produced JSON on a mismatch. |
| **Reader** | `orchestrator/tests/test_triage_prompt_contract.py`. |
| **Serialisation** | `pydantic_core.to_jsonable_python` of each reply, keyed by scenario name, then `json.dumps(..., indent=2, ensure_ascii=False, sort_keys=True)` and one newline. |

| Scenario | Hits | Previews |
|---|---|---|
| `earlier-alone` | the earlier record | its one source |
| `source-alone` | the source | none: it is shown whole already |
| `earlier-then-source`, `source-then-earlier` | both, in that order | none: the source is visible |
| `three-sources` | an earlier record three notes qualify | the two newest |
| `spoofed-reference` | an earlier record whose source is gone, after a caller wrote a note with a hand-made reference to it, every digest right | none |
| `source-deleted`, `source-edited`, `other-project` | an earlier record whose source was deleted, edited or moved to another project | none |
| `caveat-past-the-cap` | an earlier record | its one source, cut at 700 characters |

What a reader must not re-derive from prose:

* **A source's three quoted caveats end at characters 324, 665 and 924**, where
  the three passages the PRD's study found necessary ended. A 400-character
  prefix loses the last two.
* **`caveat-past-the-cap` was recorded with `write_triage.judge_field_chars`
  at 700**, not the shipped 4,000. The candidate judges no note past 4,000
  characters, so at the shipped cap a live preview is never cut. The first two
  caveats are inside the cut, the third is past it, and `truncation_facts`
  states the cut.
