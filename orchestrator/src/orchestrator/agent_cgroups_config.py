"""The ``agent_cgroups`` config section: whether each agent spawn gets its own cgroup (docs/cgroup-slice-topology.md)."""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class AgentCgroupsConfig(BaseModel):
    """The per-attempt agent cgroup switch and the period of the sweep that tidies the children."""

    model_config = ConfigDict(extra='forbid')

    enabled: bool = Field(
        default=True,
        description=(
            'True gives each new agent spawn its own agent-<id> cgroup inside the orchestrator service. '
            'It is read per spawn, so a reload affects new spawns only. The memory controller is enabled '
            'at startup whatever it says. cpu_governance.exec_path set also turns it off.'
        ),
    )
    sweep_interval_secs: float = Field(
        default=600.0,
        gt=0,
        description='The period of the sweep that removes empty agent children. It is restart-tier.',
    )
