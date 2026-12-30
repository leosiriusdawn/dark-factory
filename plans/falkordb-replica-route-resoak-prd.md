# FalkorDB re-soak: 4.18 → 4.24 → 6.4 by the replica route

**Status:** active. Authored 2026-12-18 from Leo's ruling on gate 7795 (escalation
esc-7795-2, option A: hold on 4.18, prepare, re-soak the new route).
**Consumer:** gate task 7795, re-armed for 2027-01-19T09:00Z behind this PRD's last task.

## Goal

When gate 7795 next fires, Leo can rule on a FalkorDB upgrade from one report,
`plans/falkordb-replica-route-soak-2027-01.md`, which says for each criterion below
whether it passed, with the record behind every figure. The report answers two questions:

1. Is the newest 4.24.x a safe place for production to move to in place?
2. Does the route upstream now supports (4.24, then a 6.4 replica, switch over, and
   switch back if needed) work on our data without losing anything?

Before then, fused-memory stops provisioning node fulltext indexes with a call that the
6.x engine refuses, so its own test suite can run on a 6.x server at all.

This PRD upgrades nothing. A cutover PRD is written only if Leo then rules to go.

## Background

Production FalkorDB (compose service `falkordb`, FalkorDB 4.18.0 on Redis 8.6.2) is the
graph store behind fused-memory for every project. The first soak, task 12459
(`plans/falkordb-6.2.1-soak-2026-12.md`), tested 6.2.1 and said hold. A team
investigation on 2026-12-17 changed four things. Each line below was measured or read
that day; release notes are upstream's.

- **6.2 is a dead line.** 6.2.1 is its last release. 6.4.0 shipped 2026-12-15 (tag
  `6.4.0-redis`; the untagged build is Valkey and cannot read our files). The range index
  moved out of RediSearch into FalkorDB itself, so no 6.2.1 measurement of plans, speed
  or stopwords carries over.
- **Upstream supports a way back.** 4.24.0 (2026-12-10) speaks the 6.4 replication
  format. The 6.4.0 upgrade notes say: go through 4.24, add a 6.4 replica, switch over,
  and keep the 4.24 node as a replica to switch back to. `EFFECTS_VERSION 3` must be set
  on the 4.24 node and must not be passed to 6.4.
- **A smoke test of that route worked** on empty servers with a 500-node graph carrying
  range, fulltext and vector data (4.24.1 and 6.4.0): attach, switch over, a forced full
  resync from 6.4 to 4.24, and switch back all kept every write. Three hazards showed:
  - `GRAPH.COPY` on the 6.4 master made the attached 4.24 replica exit 139 (upstream
    FalkorDB#4118, open). It recovered after a start and re-attach.
  - A replica restarted by docker came back as a standalone master, because a
    `REPLICAOF` given at run time is not persisted.
  - 6.4.0 loading a 4.18 append log directly replays the old
    `db.idx.fulltext.createNodeIndex` call, refuses it, logs CRITICAL and then serves
    without the node fulltext index.
- **The first soak's failures shrank.** Its 9.9x slower operation, `edge_bfs_d1`, has no
  production caller: only `fused-memory/scripts/falkordb_soak_workload.py::build_ops` and
  tests reach `FalkorEdgeSearch.edge_bfs_search` and `node_bfs_search`, and no production
  call passes `center_node_uuid`. 75 of its 80 failing tests come from the one
  provisioning call above (upstream FalkorDB#2540, open; the documented workaround is
  `CREATE FULLTEXT INDEX`).

Two findings are new risks:

- **Stopwords can silently stop applying on 6.x.** On 6.2.1 a fulltext index ignored its
  stopword list whenever the label already had a range index, which includes every graph
  loaded from 4.18 files, while `CALL db.indexes()` still listed the words (upstream
  FalkorDB#2449, open). In the 6.4.0 smoke test the list was applied on a graph received
  by replication. One sample, so this is measured properly below.
- **One crash stays for good on 4.x.** A stopword inside an IN-list on an indexed label
  (FalkorDB#3348) segfaults every 4.x server and upstream will not fix it there.

4.24.1 loads 4.18 files in place. 4.18 refuses files saved by 4.24.1
(`Can't handle RDB format version 15`: the images moved from Redis 8.6.2 to 8.10.2), so
the hop to 4.24 is one-way for files.

## Sketch of approach

Five steps, each a task (labels in the decomposition plan):

1. **α** changes how fused-memory issues node fulltext index statements. Safe on 4.18.
2. **β** teaches the soak tools replica pairs, the new probes, server-side timing and an
   endurance load.
3. **γ** measures 4.18 → 4.24 in place, on a private copy of production.
4. **δ** measures the replica route on a private copy: attach, switch over, forced
   resync, switch back.
5. **ε** measures 6.4's behaviour as a server, then leaves a 6.4 master with a 4.24
   replica running under a light load. **ζ** reads that pair after at least 72 hours,
   removes it, and writes the verdict.

Every measurement runs in private containers named `falkordb-soak-*`. Production is
touched only by the read-only copy-out and the reads the first soak used
(`OPERATIONS.md` §"Experiments never touch production FalkorDB").

## Resolved design decisions

**D1. Versions.** Each measurement task tests the newest `v4.24.x` tag and the newest
`6.4.x-redis` tag that exist when it starts, pulled and run by digest, and records both.
All four measurement tasks use the same pair: δ, ε and ζ reuse γ's digests from the
report. A newer minor line (4.26, 6.6) is named in the report and not tested, because
upstream's route statement covers 4.24 with 6.4.

**D2. The criteria are fixed here and nowhere else.** The report cites them by number.
Task descriptions point at this section. A task that cannot measure a criterion writes
`not measured` with the reason, which counts as a fail for the verdict. A departure from
a procedure in this PRD is listed in the report's "Deviations" section.

A criterion is judged per candidate: 4.24.x in γ, 6.4.x in δ, ε and ζ.

| # | Criterion | Fails when |
|---|---|---|
| K1 | Data equality | After any hop, the census of the candidate differs from its reference in any graph's label counts, type counts or index catalog (range, fulltext and vector rows). Server config keys may differ. The reference is the 4.18 control for a load from files, and the pair's master for a replication step. |
| K2 | Switch-back loses nothing | After switch-over, writes on 6.4, a forced full resync of the 4.24 replica, a restart of that replica, and switch-back: the 4.24 master's census differs from 6.4's last census, or any write issued under 6.4 cannot be read on 4.24 by its uuid, or 4.24 restarted alone from its own files does not serve an equal census. |
| K3 | No crash, no stall | Any EXITED or STALLED boot in at least 30 SIGTERM and 10 SIGKILL restarts of the append-log shape from the first soak and 3 restarts on real data; or either server of a pair exits or stops answering PING outside a deliberate step and outside the graph-copy probe (R3); or, at the endurance read, either server is down or its log holds `crashed by signal`. |
| K4 | No workload errors | Any error in the sequential or the concurrent phase. |
| K5 | Speed of what production runs | For any production operation, the candidate's p95 of server-reported execution time is more than 1.5 times the control's in every one of at least three interleaved rounds. |
| K6 | Our tests | A fused-memory live test passes on the 4.18 control and fails on the candidate, other than the five tests in D4. |
| K7 | The stopword IN-list query | `MATCH (n:Entity) WHERE n.uuid IN [...]` with a stopword in the list makes 6.4 exit, on a fresh graph whose label has a range index and a stopword list shown to be applied, or on the migrated copy. |

**Verdict rule.** The report gives two verdicts. *4.24 in place* passes when K1 and
K3 to K6 pass for 4.24. *6.4 by the replica route* passes when K1 to K7 pass for 6.4
and K1 to K3 pass for 4.24. Anything else is HOLD. The soak recommends; Leo rules.

K5's bound and round rule come from the first soak, whose round-to-round p95 spread
reached 2.3 on wall time at load average 115 to 300. Server-reported time on the same
kind of host spread 1.03 to 1.39 in most cases on 2026-12-17, so one round over 1.5 is
weak evidence and all rounds over 1.5 is not.

**D3. Reported, not judged.** These go in the report for Leo to weigh:

| # | Measurement |
|---|---|
| R1 | Whether each node label's stopword list is applied on the migrated graphs, shown by a query and not by the catalog, and how far `search` and `search_nodes` results move against the control (overlap of the top results for the workload's sample). |
| R2 | `used_memory` and resident memory of each candidate against the control: after load, after the workload, and over the endurance run. |
| R3 | `GRAPH.COPY` on the 6.4 master with the 4.24 replica attached: does the replica exit, and how long until it is back in sync. |
| R4 | Time of every cutover step at today's size: copy-out, 4.24 load, first sync of the 6.4 replica, switch-over, forced full resync, switch-back, restart. |
| R5 | Who can read the data directory under each image's default start, and when the container is started as the host's own user. |
| R6 | 4.18 files loaded directly by 6.4, as they are and after a 4.18 `BGREWRITEAOF`: which indexes exist afterwards. |
| R7 | 4.18 loading files saved by 4.24. |
| R8 | On 4.24: the stopword IN-list query, and the 2026-08-05 shape (an `EVAL` that `RESTORE`s a `DUMP` on the same server). |
| R9 | The two undirected relationship reads in `fused-memory/src/fused_memory/maintenance/cross_graph_move.py` (`_read_edge_fact_embedding` and the `MATCH ()-[e:RELATES_TO {uuid: $uuid}]-()` probe): results on 4.24 and 6.4 against 4.18. 4.24.0 changed undirected relationship-index scans (FalkorDB#4194). |
| R10 | Plans and timings of the operations with no production caller. |
| R11 | Compose's `FALKORDB_ARGS`, fused-memory's settings, identity and index-catalog readers, and the digest-pin form, on both images. |
| R12 | Unplanned full resyncs and link drops during the endurance run. |

**D4. Five tests pin 4.18 behaviour and are exempt from K6.** Each is still run and
reported. Their owner is gate task 7795: a cutover ruled there must re-pin them.

| Test | Why it differs on 6.x |
|---|---|
| `tests.test_falkor_edge_search_integration.TestEdgeBfsLeg::test_issued_cypher_plans_without_a_per_row_scan` | The search has no production caller; the 6.x planner places the origin scan above an `Argument`. |
| `tests.test_falkor_edge_search_integration.TestNodeBfsLeg::test_issued_cypher_plans_without_a_per_row_scan[group-scoped]` | Same. |
| `tests.test_falkor_edge_search_integration.TestNodeBfsLeg::test_issued_cypher_plans_without_a_per_row_scan[unscoped]` | Same. |
| `tests.test_drop_vector_indices_integration.TestDropRebuildWindow::test_drop_vector_index_opens_a_rebuild_window_the_barrier_closes` | Pins the transient rebuild row 4.18 shows after `DROP VECTOR INDEX`. |
| `tests.arm_harness.test_live_replay_integration::test_index_definitions_ignore_statistics_and_see_definition_changes` | Its precondition, that a write moves an index statistic, is a 4.18 behaviour. |

**D5. Node fulltext provisioning (α).** One statement form on every server version, no
version switch.

- `fused-memory/src/fused_memory/backends/falkor_indices.py::plan_index_statements` stops
  passing graphiti's `CALL db.idx.fulltext.createNodeIndex(...)` text through. For a
  label with no fulltext index yet it issues
  `CREATE FULLTEXT INDEX FOR (n:<Label>) ON (...) OPTIONS {stopwords: [...]}`, with the
  list imported from `graphiti_core.driver.falkordb.STOPWORDS`. Without `OPTIONS` the
  server applies no stopwords at all (measured on 4.18 and 6.2.1).
- For a label that already has some fulltext properties it issues a bare
  `CREATE FULLTEXT INDEX` over the missing properties only. Every other form is refused
  there (`already indexed`, `Can not override index configuration`), which is why
  today's code can never repair a partly covered label.
- Node fulltext statements are planned before range statements. On 4.18 the order makes
  no difference. On 6.2.1 it decided whether stopwords applied.
- `expected_index_set` keeps reading graphiti's statements, so the expected set still
  follows a graphiti upgrade. `parse_index_statement` learns the `OPTIONS {...}` tail, so
  every planned statement parses back to the specs it covers.
- Production's graphs are fully provisioned, and
  `fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend._ensure_indices_locked`
  plans only what the catalog lacks. So this change sends production nothing.
- Tests and fixtures that issue the procedure call themselves move to the planner's
  statement or the DDL form, so the live suite is version-neutral. The index-creation
  guard in `fused-memory/tests/test_falkor_index_barrier_guard.py` (`_INDEX_CREATION`)
  must also match `CREATE FULLTEXT INDEX`, or a converted test silently leaves its scope.

**D6. Soak tools (β).** Existing tools gain features; one new file holds the probes.

- `scripts/falkordb_soak_container.py`:
  - a private docker network for a pair, and `start` options to join it;
  - `replicate` (make one private container a replica of another, wait for the link, and
    write the replica setting into the container's own config so a restart keeps it);
  - `promote` (make a replica the master and re-point the other), and `force-full-resync`
    (wipe a replica and re-attach, asserting from the server's own counters that a full
    resync happened);
  - `start-load` (a third private container running a looping light load from a script
    copied into it, which also samples both servers' memory to a file inside itself) and
    `collect-load` (copy that file out);
  - every container it creates carries docker labels naming its owner task and an expiry
    time, and `expired` lists private containers past their expiry;
  - every command still refuses any name outside the `falkordb-soak-` prefix.
- `fused-memory/scripts/falkordb_soak_census.py` records vector index rows as well, and
  diffs them.
- `fused-memory/scripts/falkordb_soak_workload.py`: each operation declares whether
  production issues it, and the run records the server-reported execution time of every
  statement an operation issued (`QueryResult.run_time_ms` in the falkordb client) beside
  wall time. `search_centered` and the three `edge_bfs_d*` operations are declared
  non-production (Background). The summary step that the first soak did by hand becomes a
  command that applies K5.
- New `fused-memory/scripts/falkordb_soak_probes.py`, refusing production's endpoint like
  its siblings: the stopword-application probe (R1, by query), the stopword IN-list probe
  (K7, R8), the result-overlap comparison (R1), and the two relationship reads (R9).
- The endurance load issues episode-shaped writes, fulltext and range reads, and creates
  and deletes an indexed scratch graph on a cycle. It never issues `GRAPH.COPY`.

**D7. The endurance run.** ε leaves a 6.4 master with a 4.24 replica attached, both
loaded with the copy, plus the load container. This is the state production would sit in
during an observation window. ζ runs at least 72 hours after ε is done (a `delayed`
milestone), reads the pair, applies K1 and K3, reports R2 and R12, and removes
everything. If the host or docker restarted in the window, ζ says so from docker's own
start time and reports the run as inconclusive for K3 without inventing a result.

**D8. Later stages run whatever earlier stages found.** A failed criterion does not stop
the next task. If a stage is physically impossible (4.24 cannot load the copy at all),
the task records that, marks the dependent criteria `not measured`, and finishes.

**D9. Resource bounds.** At most three loaded servers run at once (control, 4.24, 6.4),
each with the harness's 16 GB cap, and the workload runs on one at a time. The endurance
pair is two loaded servers and nothing else of this PRD runs beside it.

## Pre-conditions for activating

- The four images are pullable by digest (measured 2026-12-17 for 4.18.0, 4.24.1 and
  6.4.0-redis).
- γ carries a dated milestone, 2027-01-05T09:00Z, so the releases are three weeks old
  when measured.
- Nothing else. α and β have no prerequisites.

## Cross-PRD relationship

No cross-PRD seams. The cutover PRD does not exist and is not a consumer: every
mechanism here is consumed inside this PRD or by gate 7795.

| Other work | Direction | Mechanism | Owner | Status |
|---|---|---|---|---|
| Gate task 7795 | consumes | the report's two verdicts | this PRD (ζ) | queued |
| Task 10125 (refuse a stopword project id) | independent | guards the 4.x IN-list crash | task 10125 | taken off the follow-up holder 2026-12-18 |
| Task 7548 (retire the `+ ''` string-bound workaround) | independent | waits on an upgrade | task 7548 | unchanged |

## Approach choice

Bare B. Two packages are touched (`fused-memory`, `scripts`), there is one production
mechanism (D5), and no load-bearing seam changes: provisioning keeps its catalog-first
diff and its result type.

## Decomposition plan

| Label | Task | Touches | Prereqs | Observable signal |
|---|---|---|---|---|
| α | Node fulltext indexes provisioned by `CREATE FULLTEXT INDEX` (D5) | `fused-memory` src and tests | — | On the scratch FalkorDB in CI: `ensure_indices` on a fresh graph creates the full expected set with nothing failed and issues no `createNodeIndex`; a node named `the zebra` is found by `zebra` and not by `the` on each of Entity, Episodic and Community; after one fulltext property is dropped, a second `ensure_indices` creates exactly that property and stopwords still apply. |
| β | Soak tools: replica pairs, probes, server-side timing, endurance load (D6) | `scripts`, `fused-memory/scripts` and their tests | — | Unlocks γ, δ, ε, ζ. Its own check: on two empty private containers of the production image, `replicate`, `promote` and `force-full-resync` each leave the pair with an equal census, and `expired` lists a container whose expiry label has passed. |
| γ | Stage 1: 4.18 → newest 4.24.x in place | report, records | β; milestone 2027-01-05 | The report exists with section `## Stage 1: 4.18 to 4.24 in place`, a verdict line for K1 and K3 to K6 on 4.24, and R4, R5, R7, R8, R9, R11 for 4.24. |
| δ | Stage 2: the replica route | report, records | γ | Section `## Stage 2: the replica route` with K1 and K2 for 6.4, K1 to K3 for 4.24 as a replica, and R3, R4, R6. |
| ε | Stage 3: 6.4 as a server, then start the endurance pair | report, records | δ, α | Section `## Stage 3: 6.4 as a server` with K3 to K7 for 6.4 and R1, R2, R5, R9, R10, R11; and `docker ps` shows the labelled endurance pair and its load container. |
| ζ | Stage 4: read the endurance pair, write the verdict, clean up | report, records | ε; 72 h delayed milestone | Section `## Stage 4: endurance` and `## Verdict for gate 7795` with both verdicts under the verdict rule; `scripts/falkordb_soak_container.py expired` and `docker ps -a --filter name=falkordb-soak` list nothing. |

ζ is the signal leaf. Gate task 7795 depends on ζ.

γ to ζ all write `plans/falkordb-replica-route-soak-2027-01.md` and the records folder
`plans/falkordb-replica-route-soak-2027-01/`, so they are serialized by dependency. The
folder holds data records only (JSON and text), never scripts.

**What each measurement task does**, beyond its signal:

- **γ.** Copy production out (read-only). Load it on a 4.18 control and, as it is, on
  4.24 with compose's arguments; diff the census (K1). Restart soak (K3). Workload in
  interleaved rounds against the control, sequential then concurrent (K4, K5). The 40
  live modules on fresh empty servers of each (K6). Then the reported items.
- **δ.** Fresh copy-out. 4.24 with `EFFECTS_VERSION 3`, loaded from the copy; 6.4 attached
  as its replica. Census after first sync, after writes on 4.24, after switch-over and
  writes on 6.4, after a forced full resync of 4.24, after a restart of the 4.24 replica,
  and after switch-back (K1, K2). The graph-copy probe runs last on a pair that has been
  re-synced, since it is expected to take the replica down (R3).
- **ε.** Fresh copy-out; 6.4 loaded by the replica route, then promoted. Restart soak on
  6.4 (K3). Workload against a 4.18 control (K4, K5). Live modules on a fresh empty 6.4,
  with α on main (K6). The IN-list probe (K7). The reported items. Last: re-attach a
  4.24 replica, start the load container, label all three with ζ's task id and an expiry
  five days out, and record the starting memory.
- **ζ.** `collect-load`; census of both servers; container states, exit codes, log scan,
  replication counters. Remove the three containers, the network and any copy
  directory. Write stage 4 and the verdict.

## G7 walk (advisory at authoring)

- `holds-owned-and-bounded`: the endurance pair is a held resource. Owner and expiry are
  docker labels (D6), ζ is the exit, `expired` is where an operator sees an overdue
  pair, and gate 7795's text tells its reader to run it.
- `exceptions-owned-or-ratified`: D4's five exemptions each name their owner, task 7795.
- `one-fact-one-home`: the criteria live in D2 only; the report and the tasks cite them.
- `readers-prove-their-producer`: ζ reads memory samples the load container wrote. A
  missing or empty sample file is reported as `no samples`, never as flat memory.
- `guards-exercise-behaviour`: α's stopword checks query the index. The catalog's
  stopword column is not evidence, since 6.2.1 listed words it did not apply.
- `no-silent-fail-soft`: a probe that cannot run returns `not measured` with a reason,
  distinct from pass and fail (D2).

## Out of scope

- Any change to production's image, compose file, data directory or the recreate gate.
- The cutover runbook, a graph-write hold, the data-directory ownership fix for
  `scripts/falkordb_aof_gate.py`, and an exporter for an exact rollback. Each belongs to
  a cutover PRD, written only if gate 7795 rules to go.
- Rewriting the breadth-first search legs for the 6.x planner. They have no production
  caller, and the candidate rewrite was validated only against 6.2.1's planner.
- Dropping index-level stopwords altogether. R1 and K7 give the evidence to decide it.

## Open questions

1. **Sample size for R1's overlap.** Suggested: the workload's 40-entity, 40-fact sample
   and the top 10 results. Decide in β.
2. **The endurance load's rate.** Suggested: about one write and five reads a second,
   and one scratch-graph create and delete a minute. Decide in β; record it in ε.
3. **Restart soak on real data for 4.24 as a replica.** Suggested: the three real-data
   restarts in δ are of the 4.24 replica with its persisted replica setting. Decide in δ.
