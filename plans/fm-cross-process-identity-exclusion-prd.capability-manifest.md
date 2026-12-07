# Capability manifest: cross-process identity exclusion for fused-memory

PRD: `plans/fm-cross-process-identity-exclusion-prd.md` (committed `c32f8c7fbd`). Machine-readable twin:
`plans/fm-cross-process-identity-exclusion-prd.capability-manifest.yaml`, which holds the capability
list and current verdicts. Pointers were checked against main on 2026-12-06. Signal leaves: β (the
two-process test) and π (the live observation).

## α — identity_holds module and operator CLI
- abstract-socket precedent: `grep:fused-memory/src/fused_memory/server/main.py::_acquire_singleton_lock` (PASS)
- the module, holder lookup via /proc (no SO_PEERCRED), and the CLI: capability→producer (built here) (PASS)

## β — identity_lock across processes
- λ's contract: `grep:fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend.identity_lock` `grep:fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend.identity_locks` (PASS)
- callers moved onto the accessor: `grep:fused-memory/src/fused_memory/services/memory_service.py::MemoryService._bounded_identity_lock` `grep:fused-memory/src/fused_memory/maintenance/cross_graph_move.py::_identity_locks` (PASS)
- holds module: producer α, upstream (PASS)
- caller-class accessor and two-process harness: capability→producer (built here) (PASS)

## γ — the worker defers foreign-held groups
- claim point and slot: `grep:fused-memory/src/fused_memory/services/durable_queue.py::DurableWriteQueue._worker_loop` `grep:fused-memory/src/fused_memory/services/durable_queue.py::DurableWriteQueue._process_item` (PASS)
- worker lock site: `grep:fused-memory/src/fused_memory/services/memory_service.py::MemoryService._execute_graphiti_write` (PASS)
- foreign-hold probe: producer β, upstream (PASS)
- deferral without an attempt, and foreign_hold in queue stats: capability→producer (built here) (PASS)

## δ — raw identity writes, phase window, Phase B, census
- raw sites: `grep:fused-memory/scripts/migrate_cross_graph_leak.py::rekey_node_in_place` `grep:fused-memory/scripts/consolidate_namespace_families.py::delete_junk_key` `grep:fused-memory/scripts/purge_knowlive_namespace.py` (PASS)
- phase mutators: `grep:fused-memory/src/fused_memory/maintenance/cross_graph_move.py::recreate_subgraph_relationships` `grep:fused-memory/src/fused_memory/maintenance/cross_graph_move.py::delete_source_node` (PASS)
- census home: `grep:fused-memory/tests/test_store_mutation_conformance.py` (PASS)
- maintenance bound: producer β, upstream (PASS)
- REKEY as a locked mutator: capability→producer (built here) (PASS)
- Phase B release-between-specs: OPEN. This leaf's scratch-FalkorDB rehearsal decides it.

## ε — server-owned startup duties
- today's maintenance home: `grep:fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend.initialize` (PASS)
- server start order: `grep:fused-memory/src/fused_memory/server/main.py::run_server` (PASS)
- operator factory: `grep:fused-memory/src/fused_memory/maintenance/_utils.py::maintenance_service` (PASS)
- stamp identity: `grep:shared/src/shared/process_identity.py::capture` (PASS)
- server-only maintenance and the served stamp: capability→producer (built here) (PASS)

## π — deployment, observed live
- observations depend on α, β and ε, all upstream. They are recorded on the task as a manual check (PASS)

## ζ — refuse a FULL opening on an unserved folder
- served stamp: producer ε, upstream; π stamped the live folder first (PASS)
- QueueNotServed refusal and runbook row: capability→producer (built here) (PASS)
