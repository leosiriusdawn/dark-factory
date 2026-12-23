# Provenance — `related_notes` fixtures

These fixtures exist so the orchestrator's related-note render is tested
against the bytes fused-memory's `search` tool actually emits when it decorates
an earlier record with a separate warning (PRD
`plans/write-triage-shadow-prd.md` §3, leaves δ and δ2), not against a shape
written from its docstring. A hand-built preview would let the briefing pass
whatever label, id key or origin projection production actually carried.

## The rule

> **If a test that reads these bytes fails, the fused-memory/orchestrator seam
> has drifted.** Re-record the fixture from the producer (below) and fix the
> **consumer**. Do **NOT** edit a fixture to make a test pass.

---

## `replies.json`

One JSON object mapping each scenario name to the `search` tool's reply for it.

| | |
|---|---|
| **Grounding** | **Real producer over a stub scenario.** The real `search` MCP tool (`fused-memory/src/fused_memory/server/tools.py::create_mcp_server` → `fused-memory/src/fused_memory/server/grouped_read.py::group_search_results`) ran with a real `fused-memory/src/fused_memory/server/related_notes.py::RelatedNotes`; only the memory service's reads, the related-note index and the record hydration are stubbed. The service's `config.write_triage.judge_field_chars` is a mock attribute, so `fused-memory/src/fused_memory/server/write_triage_judge.py::resolve_judge_field_chars` falls back to the shipped default (4,000). |
| **Producing code sites** | `fused-memory/src/fused_memory/server/related_notes.py::project_related_notes` hangs the previews on the earlier record's entry under `related_notes`, each built by `related_notes.py::_preview`: `label`, `id` (the source), `content` (`grouped_read.py::amendment_clip` at the cap, with the counted marker `…[+N chars elided]`), `created_at`, `metadata` (the source's origin tags, `grouped_read.py::nested_entry_metadata`) and, when cut, `truncation_facts`. `related_notes.py::RelatedNotes.decorate` turns a fault into the reply's `related_notes_unavailable`. |
| **Pinning test** | `fused-memory/tests/server/test_related_note_search_reply.py` re-produces every scenario and asserts equality, printing the produced JSON on a mismatch. |
| **Readers** | `orchestrator/tests/test_related_note_briefing.py`, through `orchestrator/tests/_briefing_helpers.py::recorded_related_reply`. |
| **Serialisation** | `pydantic_core.to_jsonable_python` of each tool result, gathered into one object keyed by scenario name in sorted order, then `json.dumps(..., indent=2, ensure_ascii=False)` plus one trailing newline. |

The ids: earlier record `11111111-…-111111111111` (with two amendments:
ordinary `22222222-…-222222222221` and contesting `…-222222222222`), a second
earlier record `11111111-…-111111111112` with no children, and the sources
`33333333-…-333333333331` (the warning), `…-333333333332` (a long warning)
and `…-333333333333` (a reify warning).

| Scenario | Hits | What the reply carries |
|---|---|---|
| `earlier-with-warning` | the earlier record `…111` | its grouped amendments, then one preview of `…331`, 1,000 characters, uncut |
| `source-alone` | the warning `…331` itself | no preview: a source is never decorated with its own warning |
| `warning-over-the-cap` | the earlier record `…112` | one preview of `…332`, cut at 4,000 characters with a truncation fact |
| `foreign-warning` | the earlier record `…112` | one preview of `…333` whose `metadata` carries `src_project: reify` before `project_id: dark_factory` |
| `decoration-failed` | the earlier record `…111` | no preview, and `related_notes_unavailable: {"error_type": "RuntimeError"}` |

Load-bearing facts a reader must not re-derive from prose:

* **The warning's three quoted spans `"warning N: never run the migration
  twice"` end at characters 324, 665 and 924** of its content, where the three
  necessary passages of the PRD's study ended. A 400-character prefix loses
  the last two.
* **The long warning's first span ends at character 3,990, inside the cap, and
  its second at 4,400, past it.** Its `content` is 4,000 characters followed by
  `…[+600 chars elided]`, and its `truncation_facts` say so.
* **Every preview's `label` is `Related note (separate record)`**, and its
  source id is under `id`, never `source_id`.
* **The source's own hit in `source-alone` carries its `related_note`
  reference in `metadata`.** That is server-owned provenance, not a preview:
  a consumer that renders anything from it has read the wrong field.
* **The contesting amendment sorts second** in `grouped.amendments`, so a
  renderer that shows it first has read the `contested` marker.
* **Every reply carries `task_facts: {"unavailable": "no task store
  configured"}`**, because the stub server has no task store.
