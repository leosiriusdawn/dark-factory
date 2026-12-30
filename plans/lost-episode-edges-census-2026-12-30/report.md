# Graph edges lost to episode dedup: census of 2026-12-30

Task 15661. The defect was fixed by task 15596. This report counts the damage.
It repairs nothing and re-ingests nothing.

## 1. Answer

**31,591 edges were deleted by mistake, about 6% of what the graphs would
otherwise hold.** Each one carries the defect's own trace, so this is a count,
not an estimate. A further 2,787 listed edges are missing for a reason nobody
recorded. Under the task's literal definition (listed, missing, not known to be
deliberate), the ceiling is therefore 34,378.

2,290 of the lost edges (7%) can be copied back from an older copy of the
database without an LLM. For the other 29,301, re-ingest is the only route
found. Redis will soon delete its own files of that older copy. They are
preserved in the docker volume described in section 7.

| Graph | Edges stored now | Lost to dedup | Missing, cause unknown | Lost, still in the 23 December copy | Episodes to re-ingest |
|---|---:|---:|---:|---:|---:|
| dark_factory | 189,300 | 10,575 | 866 | 518 | 6,778 |
| reify | 142,758 | 9,673 | 703 | 668 | 5,488 |
| solar_challenge | 47,106 | 4,119 | 851 | 15 | 2,771 |
| solar_challenge_platform | 56,121 | 3,596 | 72 | 0 | 2,298 |
| scoping_intake | 28,302 | 1,849 | 33 | 0 | 1,295 |
| stream_touch | 20,990 | 1,102 | 48 | 0 | 774 |
| autopilot_video | 4,909 | 279 | 40 | 0 | 180 |
| know_live | 2,457 | 172 | 167 | 0 | 119 |
| pump_web_ui | 2,557 | 130 | 5 | 0 | 82 |
| workshop_rig | 2,052 | 96 | 2 | 0 | 60 |
| **All graphs** | **497,892** | **31,591** | **2,787** | **1,201** | **19,845** |

The other eight graphs on the server lost nothing. The "all graphs" row
includes their 1,340 stored edges. The 23 December column counts the snapshot
file alone; section 5 adds the write log that follows it, which gives 2,290.

"Episodes to re-ingest" are the oldest episodes that list each lost edge, each
counted once. The `<graph>.tsv` files here list every lost and unexplained edge
with all the episodes that carried it. `summary.json` holds every count.

The data is the FalkorDB dump of 2026-12-30 16:02Z, loaded into a throwaway
container. The census never queried production. To repeat it, run
`fused-memory/scripts/census_lost_episode_edges.py` against any loaded copy.

## 2. How a lost edge is identified

Each episode node lists the edges its write touched. When one write touched the
same edge twice, the episode lists it twice. The old dedup pass took the second
mention for a duplicate and deleted the edge itself, but both mentions stayed on
the episode. So a missing edge that one episode lists twice was deleted by that
write.

All but 383 of the lost edges were deleted by a later episode than the one that
created them. They were facts that came up again.

Checks on this signature:

- **Graphs the defect never touched.** `evalmem_lme_ref_incumbent_a`, written
  without this pass, has 11 edges listed twice. `simple_algo`, first written
  after the fix was live, has 7. None of the 18 is missing.
- **After the fix.** Episodes written since then in dark_factory and reify list
  another 238 edges twice. None is missing.
- **Service log.** Between 21:00 and 22:00Z on 29 December the service logged
  "Failed to restore sibling edge" for 44 different edges. All 44 are among the
  64 this census says were lost in that hour.

Exceptions:

- 45 edges listed twice before the fix (27 in dark_factory, 18 in reify) still
  exist. The likely reason is that the dedup pass failed or did not run for
  those writes; this was not traced.
- Nothing can list an edge after it is gone, so the deleting episode should be
  the last to list it. That holds for all 31,591. The one twice-listed missing
  edge that breaks the rule (`a4e3eaa8-cc60-4464-8639-e524b82931ce`, reify) now
  lives in another graph and is not counted as lost.

## 3. What was excluded as deliberate

| Reason | Edges | How it was identified |
|---|---:|---|
| Edge was replaced and its successor names it | not counted as missing | `superseded_edge_uuid` on a stored edge |
| Edge was moved to another graph | 1,158 | the same uuid is stored in another graph of the same dump |
| A caller deleted it by id | 1,327 | a successful `delete_memory` row with `store=graphiti` in the write journal |

28 of these (22 moved, 6 deleted by a caller) also carry the twice-listed trace.
They are left out of the lost count. The journal's other delete-by-id operation,
`remove_edges`, has no rows.

Some deliberate deletions leave no record per edge, so their edges are in the
"cause unknown" column:

- the dedup pass doing its intended job on a real duplicate;
- the pass that removes corroboration commentary (since 2026-12-07);
- duplicate removal when two nodes are merged;
- `delete_entity`;
- maintenance sweeps that ran before their deletions were journaled.

These cannot inflate the 31,591, because none of them makes an episode list an
edge twice. Two gaps remain: the write journal starts on 2026-04-07, ten days
after the defect was introduced, and the paths above were never journaled.

## 4. When the damage happened

The defect was committed on 2026-03-28 (`12824d5605`). The earliest loss found
is from 2026-04-06 and the last from 2026-12-30 00:13:39Z. Losses stopped at
the fused-memory restart of 00:22:27Z that day, not at the later 15:12Z restart
named in the task.

| Month of the deleting episode | Lost edges |
|---|---:|
| 2026-04 | 513 |
| 2026-05 | 970 |
| 2026-06 | 274 |
| 2026-07 | 300 |
| 2026-08 | 209 |
| 2026-09 | 98 |
| 2026-10 | 7,209 |
| 2026-11 | 5,909 |
| 2026-12 | 16,109 |

93% of the loss is from October onwards. This census did not look into why.
The months come from joining each TSV's `deleting_episode` to that episode's
`created_at` in the dump.

## 5. What older copies still hold

**The two temp files named in the task hold no lost edge.** Neither
`temp-1.rdb` (2026-11-23) nor `temp-3368255.rdb` (2026-12-29) loads.
`redis-check-rdb` stops inside the `reify` graph in the first and inside a
`dark_factory` part in the second. Decoding the data before each cut gives only
nodes: 58,492 of reify's 60,091, and 27,066 of the 100,000 in the dark_factory
part. FalkorDB writes edges after nodes, so neither file reached them. No record
in either has a lost edge's uuid as its own. The complete graphs in those files
are test graphs and graphs that lost nothing.

**Redis's append-only file does hold lost edges.** It has two parts:

- The base, `appendonly.aof.26.base.rdb`, is a complete snapshot of every graph
  at 2026-12-23 22:06Z. It loads normally and holds 1,201 lost edges.
- The increment, `appendonly.aof.26.incr.aof`, logs every write since. It adds
  1,089 more.

Together they hold **2,290 lost edges**: 1,270 in reify, 1,001 in dark_factory
and 19 in solar_challenge. That includes all 2,289 edges deleted after the base
was taken. They also hold 58 of the "cause unknown" edges.

The increment was counted with a one-off scan of the preserved copy. It reads
the file as a stream of Redis commands and looks only at graphiti's edge save:
a `GRAPH.QUERY` containing both `UNWIND $entity_edges` and `SET r = edge`. From
that command it takes each edge's own id, matched by

    (?<![\w$])uuid: ?["']([0-9a-f-]{36})["']

which skips `source_node_uuid` and `target_node_uuid`. There are 2,333 such
commands, and 2,289 lost edges appear in them, always in the graph that lost
them. (1,200 of those are also in the base, because graphiti re-saves an edge
when it comes up again.) `GRAPH.EFFECT` entries added nothing. An earlier,
looser scan during planning gave 2,312.

## 6. What option C would cost

There are two routes, and they cover different edges.

**Route 1: copy from the append-only file.** Covers 2,290 edges with their text,
endpoints, dates and embeddings. It needs no LLM or embedding calls, but it does
need a restore script, which does not exist yet. That script must check that
both endpoint nodes still exist, since nodes may have been merged since.

**Route 2: re-ingest the episodes.** Covers the rest, in principle.

| | After route 1 | Without route 1 |
|---|---:|---:|
| Lost edges to recover | 29,301 | 31,591 |
| Episodes to re-ingest | 18,739 | 19,845 |
| Episode text, characters | 20,048,370 | 21,210,780 |
| LLM calls | about 358,000 | about 380,000 |
| Input tokens | about 739 M | about 782 M |
| Output tokens | about 37 M | about 39 M |

The token figures multiply the episode count by the mean cost of one
`add_episode`, over the 14,913 calls the write journal recorded from 1 to
30 December:

| Model | Input tokens | Output tokens | LLM calls |
|---|---:|---:|---:|
| gpt-6.1-sol | 5,185 | 1,358 | 2.0 |
| gpt-4o-mini | 34,193 | 603 | 17.1 |
| gpt-6-luna (33 calls only) | 34 | 2 | 0.0 |
| **All** | **39,411** | **1,963** | **19.1** |

Limits of these figures:

- They assume the old episodes cost about the same as December's.
- Extraction is not deterministic, so re-ingesting an episode may not bring a
  lost fact back, or may word it differently.
- Re-ingest repeats the whole episode, including the facts that survived.
- Some lost edges were already out of date. Of the 1,201 in the base copy, 350
  had been marked invalid or expired when it was taken and 851 had not. For
  edges with no surviving text this cannot be known.

## 7. The preserved copy

The files are in docker volume `df-falkordb-15661-preserved` on this host. The
production data directory was only read.

| Path in the volume | Bytes | sha256 |
|---|---:|---|
| `aof/appendonlydir/appendonly.aof.26.base.rdb` | 4,012,427,257 | `c41f16f98ea54aea2735154565c76bdce34a4da7edbc928ed4172f27f18962ef` |
| `aof/appendonlydir/appendonly.aof.26.incr.aof` | 3,316,579,593 | `90948869dcdd6625c372febe1b714cf692821e5679ed13c6985ef0eb9a213048` |
| `aof/appendonlydir/appendonly.aof.manifest` | 115 | `bc7bedebfd4c2570e356f67a1ff675b8db42618d988c8456de50ddcc602f18ce` |
| `aof/manifest.before` | 115 | same as the manifest |
| `dump/dump.rdb` | 4,234,288,246 | `1a532d0efa6b04da84d3ae2516b6fa45055c3fbab13637a1ba1bd4c80dc76894` |
| `partial/temp-1.rdb` | 279,711,744 | `4a61b19e6ed2f45a4de8b2e5f91f4284511aabd5620994b6873ea8b8460ab0e3` |
| `partial/temp-3368255.rdb` | 150,994,944 | `22a44ae11e3107795c36159467d55be57d8880b223a5ae7bfd26eb5d2988b896` |

Redis deletes its own base and increment at the next automatic rewrite, when the
two together reach 8,024,854,514 bytes. They stood at 7,407,956,030 at 17:42Z on
30 December and have grown by about 0.5 GB a day, so expect that within a day or
two. The preserved increment was copied at 16:02Z, after the losses had
stopped, so it misses no lost edge.

Removing the volume is Leo's call, to be made together with option C:

    docker volume rm df-falkordb-15661-preserved
