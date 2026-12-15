# `c3_field.json`

One `task_facts` reply field, and the grouping both of its renderers must
produce from it.

- `task_facts` is a C3 value: the shape is specified in
  `plans/live-task-facts-at-recall-prd.md` C3, as
  `fused-memory/src/fused_memory/server/task_facts_reply.py::task_facts_field`
  serialises it.
- `groups` is the agreed C4 grouping: each rendered line's heading, then each
  of its items in rendered order, exactly as rendered except for its quoted
  title. So an item carries its label and everything the line says about it:
  the finish on a status line, the status on the mentioned line, each
  waited-on task with its status, the reason a task could not be checked.
  Items are split on ` · `, except on the ambiguous line, whose numbers are
  joined by `, `. Titles are not part of it; cutting a title is each
  renderer's own formatting.
- `project_id` is the project the block is rendered for, so its own tasks are
  labelled by their bare id.
- Each task entry's `links` holds one link per result id, in `result_ids`
  order: the result's `binding`, the `relation` its writer declared (or
  `null`), and that relation's `reading` of the task's live status (or `null`),
  as `plans/fused-recall-relations-and-routes-prd.md` C3 specifies. A found
  structural item's line carries each declaration after its finish and before
  its waits; other lines carry none.
- Reading coverage: the links declare every relation word at least once, so
  each package's test that the fixture's words equal its own `Relation` enum
  fails if either package adds, drops or respells a word alone. They also
  give every reading each word can produce, so every cell of C3's reading
  table is rendered by both packages: `blocker` reads cleared (3651, done),
  withdrawn (5120, cancelled) and open (9261, pending); `fix` reads landed
  (3651), abandoned (5120) and not landed (9261); `cause` and `relevant` have
  no reading (4725, 5120). A line with several declarations carries them in
  link order.

These tests read it:

- `orchestrator/tests/test_live_task_status.py::TestRenderAgreesWithFusedMemory`
  renders it with the orchestrator's
  `orchestrator/src/orchestrator/agents/live_task_status.py::render_live_task_status`.
- `fused-memory/tests/middleware/test_recall_annotation.py::TestRenderAgreesWithTheOrchestrator`
  renders it with
  `fused-memory/src/fused_memory/middleware/recall_annotation.py::render_task_facts`.
- `fused-memory/tests/server/test_task_facts_reply.py::TestFixtureMatchesTheProducer`
  checks that its entries carry exactly the keys `task_facts_field` emits for
  each lookup kind, so a serialiser rename cannot leave it stale.
- `fused-memory/tests/middleware/test_recall_annotation.py::TestRenderAgreesWithTheOrchestrator`
  also checks every link's reading against `relation_reading`, and the
  relation words against fused-memory's `Relation`;
  `orchestrator/tests/test_live_task_status.py::TestParseLinks` checks them
  against the orchestrator's `Relation`.

The two packages cannot import each other, so this file is where their
agreement is stated once. Changing it means changing both renderers, with
both in view.
