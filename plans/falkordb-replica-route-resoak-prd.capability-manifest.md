# Capability manifest: FalkorDB re-soak of the replica route

PRD: `plans/falkordb-replica-route-resoak-prd.md`. Machine-readable twin: `plans/falkordb-replica-route-resoak-prd.capability-manifest.yaml`, which is the home of the capability list, its verdicts and its delivered checks. This file explains them. Decomposed 2026-12-18 against main `c8ca512c6e`.

Signal leaf: ζ.

No binding failed. Server behaviours that a later stage measures are bound to the 2026-12-17 measurement that makes the stage worth running; the stage reports whichever outcome it finds, so none of its signals asserts a result in advance.

## α — node fulltext provisioning
- The consumer is `grep:fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend._ensure_indices_locked`, which diffs the catalog against the expected set and executes what `grep:fused-memory/src/fused_memory/backends/falkor_indices.py::plan_index_statements` returns. Production's graphs are fully provisioned, so the diff is empty there.
- The DDL statement with its `OPTIONS {stopwords: ...}` tail is built here. The parser it must round-trip through is `grep:fused-memory/src/fused_memory/backends/falkor_indices.py::parse_index_statement`, which today refuses that tail.
- Signal basis, measured 2026-12-17 on a private 4.18.0 server: the DDL form with `OPTIONS` gives a catalog row identical to the procedure's on Entity, Episodic and Community and drops the same words; a bare DDL applies no stopwords; on a partly covered label only a bare DDL over the missing properties is accepted, and the label keeps its list.
- The index-creation guard is `grep:fused-memory/tests/test_falkor_index_barrier_guard.py::_INDEX_CREATION`. Its pattern matches `CREATE INDEX` and `createNodeIndex`, not `CREATE FULLTEXT INDEX`.

## β — soak tools
- The harness exists: `grep:scripts/falkordb_soak_container.py::start`, `grep:scripts/falkordb_soak_container.py::require_private_name`, both reached from `grep:scripts/falkordb_soak_container.py::main`.
- The replica-pair commands, the labels, the load container and `fused-memory/scripts/falkordb_soak_probes.py` are built here.
- The workload's op table is `grep:fused-memory/scripts/falkordb_soak_workload.py::build_ops`. The falkordb client's `QueryResult.run_time_ms` exists in the installed package (checked in the workspace venv).
- The census diff is `grep:fused-memory/scripts/falkordb_soak_census.py::diff_census`.
- The production refusal the probes reuse is `grep:fused-memory/scripts/_falkordb_soak_common.py::require_soak_endpoint`.

## γ — stage 1
- The read-only copy-out is `grep:scripts/falkordb_soak_container.py::copy_out`, reached from `grep:scripts/falkordb_soak_container.py::main`.
- Server-side timing and the probes come from β, upstream.
- Basis for running the stage: 4.24.1 served a 4.18.0 append log with a non-empty incr file on 2026-12-17.
- The report file is built here.

## δ — stage 2
- The replica-pair commands come from β, upstream.
- Basis for running the stage: the route kept every write on a small graph on 2026-12-17.
- The stage 2 section is built here.

## ε — stage 3
- The live suite can only run on 6.x once α has landed (producer α, upstream).
- The load container and labels come from β, upstream.
- The stage 3 section is built here.

## ζ — stage 4 and verdict
- The endurance pair is left running by ε, upstream.
- The 72-hour wait is a delayed milestone: `grep:shared/src/shared/task_metadata.py::Milestone`.
- The verdict section is built here.
