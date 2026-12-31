"""A second host answering RemoteRunner's verify ssh in-process, and the view a verify command shipped it."""

from __future__ import annotations

import shutil
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from _gate_fixtures import gate_argv, gated_remote_runner
from _verify_cache_fixtures import cache_config, clean_unscoped_gate, workspace_git

from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore
from orchestrator.task_verify_run import run_task_verify_on_worktree
from orchestrator.task_verify_spec import task_spec_from_json
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.registry import Registry
from orchestrator.verify_cache.remote_view import ShippedView
from orchestrator.verify_runner import (
    RemoteRunner,
    VerifyRunnerPool,
    result_to_json,
    run_merge_verify_on_worktree,
    spec_from_json,
)

#: The runner name every verdict of the remote host carries.
LAPTOP = 'laptop'


def _flag(words: Sequence[str], flag: str) -> str:
    return words[words.index(flag) + 1]


@dataclass(frozen=True)
class SentVerify:
    """One verify ssh: the remote command it ran, and the head of the stdin it was given."""

    command: str
    stdin_head: bytes

    @property
    def subcommand(self) -> str:
        return gate_argv(self.command)[0]

    @property
    def view(self) -> ShippedView | None:
        """The view the spec on its stdin carries."""
        parse = task_spec_from_json if self.subcommand == 'verify-task' else spec_from_json
        return parse(self.stdin_head.decode()).verify_cache


def shipped_view(command: str) -> ShippedView | None:
    """The view the remote verify *command* carries in its ``--spec``."""
    words = gate_argv(command)
    spec_json = _flag(words, '--spec')
    if words[0] == 'verify-task':
        return task_spec_from_json(spec_json).verify_cache
    return spec_from_json(spec_json).verify_cache


class RemoteHost:
    """Host R: a second checkout that answers RemoteRunner's verify ssh with the real
    runner entry of its subcommand, in-process, under *config* (by default the cache
    config of *checkout*) acting under its own host *modes*. Every push it is sent
    succeeds; *before_answer* runs after R has decided and before its verdict returns."""

    def __init__(self, checkout: Path, modes: VerifyCacheConfig, config: OrchestratorConfig | None = None) -> None:
        self.checkout = checkout
        self.config = (cache_config(checkout) if config is None else config).model_copy(update={'verify_cache': modes})
        self.commands: list[str] = []
        self.before_answer: Callable[[], Awaitable[None]] | None = None

    def runner(self, dispatcher_repo: Path) -> RemoteRunner:
        return gated_remote_runner(LAPTOP, 'laptop.local', 'origin', str(dispatcher_repo), run=self.run)

    def pool(
        self, dispatcher_repo: Path, registry: Registry, store: EventStore, modes: VerifyCacheConfig, *, task_id: str,
    ) -> VerifyRunnerPool:
        """A pool of this host alone, shipping it views of *registry* and recording into it under the dispatcher's *modes*."""
        return VerifyRunnerPool(
            [self.runner(dispatcher_repo)], event_store=store, task_id=task_id,
            verify_cache_registry=registry, verify_cache_modes=modes,
        )

    async def run(self, argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        if argv[:2] == ['git', 'push']:
            return (0, '', '')
        assert argv[0] == 'ssh', argv
        self.commands.append(argv[-1])
        words = gate_argv(argv[-1])
        sha = _flag(words, '--sha')
        workspace_git(self.checkout, 'checkout', '-q', '--detach', sha)
        result = await self._verify(words[0], sha, _flag(words, '--spec'))
        if self.before_answer is not None:
            await self.before_answer()
        return (0, result_to_json(result), '')

    async def _verify(self, subcommand: str, sha: str, spec_json: str) -> VerifyResult:
        if subcommand == 'verify-task':
            shutil.rmtree(self.checkout / '.task', ignore_errors=True)
            return await run_task_verify_on_worktree(self.checkout, self.config, task_spec_from_json(spec_json))
        assert subcommand == 'verify-merge', subcommand
        return await run_merge_verify_on_worktree(
            self.checkout, self.config, spec_from_json(spec_json), merge_sha=sha, run_unscoped=clean_unscoped_gate,
        )
