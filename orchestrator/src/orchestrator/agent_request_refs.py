"""The commits one attempt is about, under names of its own in the host's repository of the project.

They are outside ``refs/heads/task``, the only refs a sandboxed agent may
write, so no attempt can move them.
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from orchestrator.agent_execution import RemotePins
from orchestrator.agent_protocol import RequestRef
from orchestrator.gate_deployment import SshLink

__all__ = ['RequestRefs']

_PREFIX: Final = 'refs/df-agent'
_DELETE_TIMEOUT_SECS: Final = 60.0


@dataclass(frozen=True)
class RequestRefs:
    """The refs of *request* in *repository*, a path on the host that *link* reaches.

    Both operations raise ``GateUnavailable`` when the host did not carry them
    out, and both can be repeated.
    """

    link: SshLink
    repository: str
    request: RequestRef

    @property
    def _base(self) -> str:
        return f'{self._own_prefix}/base'

    @property
    def _tip(self) -> str:
        return f'{self._own_prefix}/tip'

    @property
    def _own_prefix(self) -> str:
        return f'{_PREFIX}/{self.request.request_id}-g{self.request.generation}'

    async def publish(self, pins: RemotePins, *, project_root: Path) -> None:
        """Push the base and the tip *pins* name, with their history and its annotated tags, from *project_root*.

        ``--follow-tags`` sends the tags the host lacks and moves none it has. A
        tag under a private name would be invisible to ``git describe`` there.
        """
        await self.link.push_past_a_lock(
            f'{self.link.ssh_host}:{self.repository}', '--follow-tags',
            f'{pins.base_sha}:{self._base}', f'{pins.tip_sha}:{self._tip}', cwd=project_root,
        )

    async def delete(self) -> None:
        """Remove the refs, if they are there. Their commits stay until the host's repository is next pruned."""
        await self.link.command(
            ' && '.join(
                shlex.join(['git', '--git-dir', self.repository, 'update-ref', '-d', ref])
                for ref in (self._base, self._tip)),
            what=f'deleting the refs of attempt {self.request.request_id}', timeout_secs=_DELETE_TIMEOUT_SECS,
        )
