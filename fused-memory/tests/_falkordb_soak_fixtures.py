"""Sample builders the FalkorDB soak script tests share (task 14521).

They build the sample types of fused-memory/scripts/_falkordb_soak_sampled_backend.py,
the graphiti backend falkordb_soak_workload.py and falkordb_soak_probes.py both
drive. An entity's name embeds to ``vector(n)`` and an edge's fact to
``vector(100 + n)``.
"""

from pathlib import Path

from _fm_helpers import load_script_module

SAMPLED_BACKEND_PATH = Path(__file__).parent.parent / 'scripts' / '_falkordb_soak_sampled_backend.py'
sampled_backend_module = load_script_module(SAMPLED_BACKEND_PATH, mod_name='_falkordb_soak_sampled_backend')

GRAPH = 'soak_graph'


def vector(seed: int) -> tuple[float, ...]:
    return tuple(float(seed * 10 + k) for k in range(4))


def sample(entities: int = 4, edges: int = 4, *, graph: str = GRAPH):
    module = sampled_backend_module
    return module.Sample(
        graph=graph,
        seed=7,
        entities=tuple(
            module.SampledEntity(uuid=f'ent-{n}', name=f'entity name {n}', name_embedding=vector(n))
            for n in range(entities)
        ),
        edges=tuple(
            module.SampledEdge(uuid=f'edge-{n}', fact=f'fact number {n}', fact_embedding=vector(100 + n),
                               source_uuid=f'ent-{n}', target_uuid=f'ent-{(n + 1) % entities}')
            for n in range(edges)
        ),
    )
