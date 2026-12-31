# Provenance — `grouped_search_disputed_record` fixtures

These fixtures exist so the orchestrator's disputed-record render is tested
against the bytes fused-memory's `search` tool actually emits, not against a
shape written from its docstring. `grouped_search_superseded_child/` records
why a hand-built nested entry is not good enough.

## The rule

> **If a test that reads these bytes fails, the fused-memory/orchestrator seam
> has drifted.** Re-record the fixture from the producer (below) and fix the
> **consumer**. Do **NOT** edit a fixture to make a test pass.

---

## `disputed-records.json`

| | |
|---|---|
| **Grounding** | **Real producer over a stub scenario.** The real `search` MCP tool (`fused-memory/src/fused_memory/server/tools.py::create_mcp_server` → `fused-memory/src/fused_memory/server/grouped_read.py::group_search_results`) ran over a stub memory service; only the service's reads are stubbed. |
| **Producing code sites** | The parent's own `metadata` is the search hit's, passed through. The amendment's is `fused-memory/src/fused_memory/server/grouped_read.py::nested_entry_metadata`, through `grouped_read.py::_amendment_entry`. |
| **Pinning test** | `fused-memory/tests/server/test_grouped_read_dispute.py::TestTheRecordedDisputedReplyIsWhatSearchProduces` re-produces the reply and asserts equality, printing the produced JSON on a mismatch. |
| **Readers** | `orchestrator/tests/test_memory_recall.py::TestDisputedRender`, through `orchestrator/tests/_briefing_helpers.py::recorded_search_text` with `fixtures=DISPUTED_RECORD_FIXTURES`. |
| **Serialisation** | `pydantic_core.to_jsonable_python` of the tool result, then `json.dumps(..., indent=2, ensure_ascii=False)` plus one trailing newline. |

The scenario: parent `11111111-…-111111111111` (a matched hit) is disputed by
two standalone records, `0f6c2a4e-…-5d2e1b0c9a8f` then `0f6c2a4e-…-5d2e1b0c9a90`.
Its amendment `22222222-…-222222222221` (not a hit) is disputed by the second.

Load-bearing facts a reader must not re-derive from prose:

* **`metadata.x_disputed_by` is a list of ids**, oldest mark first, on the
  parent's top-level entry and on the nested amendment alike. A supersession
  mark is a single string.
* **The two lists differ.** A renderer that shows the parent's two ids on the
  amendment, or the amendment's one on the parent, has read the wrong entry.
* **No disputing record is in the reply.** The mark is all a reader of the
  disputed record is told, so its ids are the only way to reach them.
