# Provenance — `lineage_replay_reify_2026-12-07` fixture

The reify merge lane's lane events for the evening of 2026-12-07, the episode
`plans/merge-lane-verify-base-class-2026-12-08.md` §3 "What happened in hit
-30" reconstructs. `orchestrator/tests/test_merge_lane_lineage_replay.py`
replays it through `orchestrator/src/orchestrator/merge_lane/lineage_shadow.py::LineageShadow`
(task 13293).

| | |
|---|---|
| Source db | reify's `runs.db`, `/home/leo/src/reify/data/orchestrator/runs.db`, table `events` |
| Opened | read-only: `sqlite3.connect('file:/home/leo/src/reify/data/orchestrator/runs.db?mode=ro', uri=True)`; nothing was written to it |
| Extracted | 2026-12-22, for task 13293 |
| Rows | 41, ids 1390270..1392000 |

The exact query:

    SELECT id, timestamp, task_id, event_type, data FROM events
    WHERE timestamp >= '2026-12-07T20:10' AND timestamp < '2026-12-07T22:30'
    AND event_type IN ('speculative_merge', 'speculative_discard', 'verdict_voided',
                       'merge_queued', 'merge_dequeued', 'merge_verify',
                       'merge_observation', 'merge_finalized',
                       'merge_verify_cancelled', 'merge_attempt', 'merge_blocked')
    ORDER BY id

`events.jsonl` holds one JSON object per row, in id order:
`{"id", "timestamp", "task_id", "event_type", "data"}`, where `data` is the
row's `data` column parsed with `json.loads`. The rows are verbatim and
unedited: no row was dropped, reordered or changed, and no field was added.

Rows the replay depends on:

- 1390343: 11422 `speculative_merge` onto `6005c04b75`.
- 1390796: `mr-2200bbdb` `merge_finalized` abandoned, 20:52:39.305.
- 1390839: `mr-514bbe87` queued.
- 1391343, 1391344: the batch verify and observation of `mr-6805c70a`, tip
  `6005c04b7570b197d6688a47c4351eda0af2d595`, own `5c25d026…`, links
  `mr-2200bbdb` and `mr-a9c82a84`.
- 1391391: `mr-6805c70a` landed.
- 1391414: 6795 voided, re-merged on main.
- 1391429: `mr-514bbe87` dequeued, 21:38:41.
- 1391815, 1391827: `mr-6582e10a` `merge_verify` red at
  `e5152cd01a0f1d53a6e83e29f74c2fdc26dab226`, duration 1863901 ms.
- 1391989, 1391990, 1391991: `mr-fad30b7f` verify passed at `ca3ee3a4…`,
  duration 7139946 ms, then voided at adoption.
- 1391994: 11424 `merge_verify_cancelled` cause cascade, elapsed_ms 842511,
  22:23:45.

## Regenerating

Re-run the query above against the same db, read-only, and write each row as
described. The source db keeps growing, but rows in a closed past window do
not change, so a re-extraction should reproduce the file byte for byte.
