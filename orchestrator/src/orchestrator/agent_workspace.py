"""The checkout a worker gives one attempt: a linked worktree of its own, with the task's files and a sandbox.

``AgentWorkspace`` is built from what the spool holds, so a later process
finds the workspace an earlier one made. Each attempt has its own worktree,
task roots and CLI config, in its own directory. The worker's repository is
shared by all of them, and the sandbox lets every agent write its ``objects/``
and the whole of ``refs/heads/task/`` (``agents/write_set.py``). So an
attempt's branch is its own by name only: another attempt's agent can move or
delete it. Nothing here prevents that; ``agent_outputs.py`` withholds the
verdict of a review whose HEAD was moved.
"""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

from shared.config_dir import CONFIG_DIR_PREFIX, TaskConfigDir
from shared.contained_git_env import contained_git_env
from shared.transcript import count_transcript_turns, transcript_path

from orchestrator import agent_preparation
from orchestrator.agent_execution import AgentAttemptSpec, AttemptContext
from orchestrator.agent_protocol import InputKind, RequestRef, pins_of
from orchestrator.agent_pytest_runs import open_record_dir, record_dirs
from orchestrator.agent_tool_relay import RelayedServers
from orchestrator.agent_worker_profiles import WorkerProfile
from orchestrator.agents.invocation_scope import InvocationScope
from orchestrator.agents.sandbox_dispatch import SandboxUnavailable
from orchestrator.artifacts import TaskArtifacts
from orchestrator.tree_removal import remove_tree

__all__ = ['AgentWorkspace', 'WorkspaceRefused']

_GIT_TIMEOUT_SECS: Final = 600.0
_STDERR_TAIL_CHARS: Final = 2000


class WorkspaceRefused(Exception):
    """This machine cannot give the attempt the checkout its spec asks for, so nothing may be launched in it."""


class AgentWorkspace:
    """One attempt's checkout under *directory*, linked to the worker's *repository*."""

    def __init__(
        self, directory: Path, repository: Path, spec: AgentAttemptSpec, profile: WorkerProfile,
    ) -> None:
        task_id = spec.identity.task_id
        if task_id.startswith('.'):
            raise WorkspaceRefused(f'task id {task_id!r} cannot name a directory of its own')
        self.spec = spec
        self.profile = profile
        self.worktree = directory / task_id
        self.tool_link_dir = directory
        """Where the worker answers this attempt's tool servers (``agent_tool_link.py``)."""
        try:
            self.artifacts = TaskArtifacts.for_task(self.worktree, task_id)
        except ValueError as malformed:
            raise WorkspaceRefused(str(malformed)) from None
        self.config_dir = self._lane / f'{CONFIG_DIR_PREFIX}{task_id}'
        self._repository = repository
        request = RequestRef.of(spec)
        # Under refs/heads/task/, the only branches a sandboxed agent may write (write_set.py).
        self._branch = f'task/{request.request_id}-g{request.generation}'

    @property
    def _lane(self) -> Path:
        return self.worktree / '.task'

    # --- Its life ---

    async def create(self, inputs: Mapping[InputKind, Path]) -> None:
        """Check the dispatched tip out, with *inputs* as the task's files, or ``WorkspaceRefused``.

        What a refusal or a crash leaves half made, ``remove`` drops.
        """
        try:
            await asyncio.to_thread(self._create, inputs)
        except OSError as failure:
            raise WorkspaceRefused(f'{type(failure).__name__}: {failure}') from failure

    def _create(self, inputs: Mapping[InputKind, Path]) -> None:
        self._require_history()
        pins, task_id = pins_of(self.spec), self.spec.identity.task_id
        self.worktree.parent.mkdir(parents=True, exist_ok=True)
        _git(self._repository, 'worktree', 'add', '-q', '-b', self._branch, str(self.worktree), pins.tip_sha)
        self.artifacts.init(task_id, f'Task {task_id}', '', base_commit=pins.base_sha)
        for kind, source in inputs.items():
            shutil.copyfile(source, self.artifacts.artifact_path(kind.value))
        self.artifacts.ensure_lane_symlinks()

    async def remove(self) -> None:
        """Drop the worktree, its entry and its branch. What is already gone is no error."""
        await remove_tree(self.worktree)
        await remove_tree(self.artifacts.lane_root.parent)
        await asyncio.to_thread(self._forget)

    def _forget(self) -> None:
        _git(self._repository, 'worktree', 'prune')
        if _git(self._repository, 'for-each-ref', f'refs/heads/{self._branch}'):
            _git(self._repository, 'branch', '-q', '-D', self._branch)

    # --- What a launch in it is given ---

    async def prepare_launch(self, credential: str | None = None) -> AttemptContext:
        """The machine half of the launch, or ``WorkspaceRefused``; without a *credential* it only proves it can."""
        await asyncio.to_thread(self._require_as_dispatched)
        launch = self.spec.launch
        relayed = self.profile.relayed
        try:
            prepared = await agent_preparation.prepare_launch(
                self.profile.role,
                InvocationScope(
                    strict_mcp_config=launch.strict_mcp_config, sandboxed=self.spec.sandboxed,
                    claude_md_in_system_prompt=launch.claude_md_in_system_prompt, codex_auth=launch.codex_auth,
                ),
                worktree=self.worktree, task_id=self.spec.identity.task_id, task_root=self.artifacts.task_root,
                cli_backend=launch.backend.value, declared_files=None,
                mcp=RelayedServers(tuple(relayed), self.tool_link_dir) if relayed else None, escalation_url=None,
            )
            config_dir = await asyncio.to_thread(
                TaskConfigDir, self.spec.identity.task_id, base_dir=self._lane)
        except (SandboxUnavailable, ValueError, OSError) as failure:
            raise WorkspaceRefused(f'{type(failure).__name__}: {failure}') from failure
        if prepared.sandbox is None or prepared.sandbox.backend == 'none':
            raise WorkspaceRefused('no OS sandbox would hold the agent, and a worker runs none without one')
        return AttemptContext(
            cwd=self.worktree, config_dir=config_dir.path, mcp_config=prepared.mcp_config,
            sandbox_modules=[], sandbox_extras=prepared.sandbox_extras, canon_root='',
            env_overrides=prepared.tool_env, prices=None,
            pytest_record_dir=await asyncio.to_thread(open_record_dir, self.worktree),
            oauth_token=credential,
        )

    def _require_history(self) -> None:
        pins = pins_of(self.spec)
        for name, sha in (('tip', pins.tip_sha), ('base', pins.base_sha)):
            if _completed(self._repository, 'cat-file', '-e', f'{sha}^{{commit}}').returncode != 0:
                raise WorkspaceRefused(f'{name} commit {sha} is not in {self._repository}')
        ancestry = _completed(self._repository, 'merge-base', '--is-ancestor', pins.base_sha, pins.tip_sha)
        if ancestry.returncode != 0:
            raise WorkspaceRefused(f'base commit {pins.base_sha} is not an ancestor of the tip {pins.tip_sha}')

    def _require_as_dispatched(self) -> None:
        self._require_history()
        tip = pins_of(self.spec).tip_sha
        if (head := self.head_sha()) != tip:
            raise WorkspaceRefused(f'HEAD of {self.worktree} is {head}, not the dispatched tip {tip}')
        if changed := self.source_changes():
            raise WorkspaceRefused(f'tracked files changed since the checkout: {", ".join(changed)}')

    # --- What became of it ---

    def head_sha(self) -> str:
        return _git(self.worktree, 'rev-parse', '--verify', 'HEAD^{commit}').strip()

    def source_changes(self) -> tuple[str, ...]:
        """The tracked files that differ from HEAD, in the index or the worktree. Untracked files do not count."""
        listed = _git(self.worktree, 'diff', '--name-only', '--no-renames', '--no-ext-diff', '-z', 'HEAD')
        return tuple(name for name in listed.split('\0') if name)


    def record_dirs(self) -> list[Path]:
        """The pytest record dirs its launches were given."""
        return record_dirs(self.worktree)

    def transcript_progress(self) -> tuple[int | None, datetime | None]:
        """How many turns the agent has taken and when its transcript last grew; None for what cannot be read yet."""
        session_id = str(self.spec.launch.session_id)
        transcript = transcript_path(self.config_dir, session_id)
        if transcript is None:
            return None, None
        try:
            written_at = datetime.fromtimestamp(transcript.stat().st_mtime, UTC)
        except OSError:
            written_at = None
        return count_transcript_turns(self.config_dir, session_id), written_at


def _git(where: Path, *args: str) -> str:
    """The output of one git command about the repository at *where*; ``WorkspaceRefused`` if it fails."""
    done = _completed(where, *args)
    if done.returncode != 0:
        raise WorkspaceRefused(
            f'git {args[0]} in {where} exited {done.returncode}: {done.stderr[-_STDERR_TAIL_CHARS:].strip()}')
    return done.stdout


def _completed(where: Path, *args: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ['git', '-C', str(where), *args],
            # The worker's own stdin is the controller's frame stream.
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors='replace', check=False,
            timeout=_GIT_TIMEOUT_SECS, env=contained_git_env(where),
        )
    except (OSError, subprocess.TimeoutExpired) as failure:
        raise WorkspaceRefused(f'git {args[0]} in {where} did not finish: {type(failure).__name__}') from failure
