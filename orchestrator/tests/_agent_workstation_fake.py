"""A workstation whose claude CLI and approved files a test can change, for what a trial receipt is compared with."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from _agent_attempt_fakes import trial_receipt
from _agent_roster_fakes import host_entry

from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_qualification import workstation_runtime
from orchestrator.agent_trial_receipt import TrialReceipt


@dataclass(frozen=True)
class FakeWorkstation:
    root: Path
    environ: dict[str, str] = field(init=False)

    def __post_init__(self) -> None:
        cli = self.root / 'agent-cli'
        cli.write_text(f'#!/bin/sh\necho asked >> {self.root}/reads\ncat {self.root}/version\n')
        cli.chmod(0o755)
        self.approved_files.mkdir()
        (self.approved_files / 'CLAUDE.md').write_text('Be careful.\n')
        object.__setattr__(self, 'environ', {'PATH': os.environ['PATH'], 'CLAUDE_BINARY': str(cli)})
        self.install_cli('2.1.300')

    @property
    def approved_files(self) -> Path:
        return self.root / 'approved'

    @property
    def version_reads(self) -> int:
        reads = self.root / 'reads'
        return len(reads.read_text().splitlines()) if reads.exists() else 0

    def install_cli(self, version: str) -> None:
        (self.root / 'version').write_text(f'{version} (Claude Code)\n' if version else '')

    def host(self, name: str = 'box', **fields: Any) -> dict[str, Any]:
        """``host_entry``, with this workstation's approved files."""
        host = {'approved_files': str(self.approved_files), **fields.pop('host', {})}
        return host_entry(name, host=host, **fields)

    def receipt(self, target: AgentHostTarget, **overrides: Any) -> TrialReceipt:
        """What a trial of *target* now would leave."""
        return trial_receipt(**{
            'project_id': target.project_id, 'host': target.name, 'machine_id': target.host.machine_id,
            'principal': target.host.principal,
            'runtime': workstation_runtime(self.approved_files, self.environ), **overrides,
        })
