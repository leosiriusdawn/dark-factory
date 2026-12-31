"""A second host answering RemoteRunner's verify ssh in-process, and what each verify ssh sent it."""

from __future__ import annotations

import shutil
from collections.abc import Awaitable, Callable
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


@dataclass(frozen=True)
class SentVerify:
    """One verify ssh: the remote command it ran, and the head of the stdin it was given."""

    command: str
    stdin_head: bytes

    @property
    def subcommand(self) -> str:
        return gate_argv(self.command)[0]

    @property
    def sha(self) -> str:
        words = gate_argv(self.command)
        return words[words.index('--sha') + 1]

    @property
    def view(self) -> ShippedView | None:
        """The view the spec on its stdin carries."""
        parse = task_spec_from_json if self.subcommand == 'verify-task' else spec_from_json
        return parse(self.stdin_head.decode()).verify_cache


class RemoteHost:
    """Host R: a second checkout that answers RemoteRunner's verify ssh with the real
    runner entry of its subcommand, in-process, under *config* (by default the cache
    config of *checkout*) acting under its own host *modes*. Every push it is sent
    succeeds; *before_answer* runs after R has decided and before its verdict returns."""

    def __init__(self, checkout: Path, modes: VerifyCacheConfig, config: OrchestratorConfig | None = None) -> None:
        self.checkout = checkout
        self.config = (cache_config(checkout) if config is None else config).model_copy(update={'verify_cache': modes})
        self.sent: list[SentVerify] = []
        self.before_answer: Callable[[], Awaitable[None]] | None = None

    def runner(self, dispatcher_repo: Path) -> RemoteRunner:
        return gated_remote_runner(LAPTOP, 'laptop.local', 'origin', str(dispatcher_repo), run=self._run, ssh_run=self._ssh_run)

    def pool(
        self, dispatcher_repo: Path, registry: Registry, store: EventStore, modes: VerifyCacheConfig, *, task_id: str,
    ) -> VerifyRunnerPool:
        """A pool of this host alone, shipping it views of *registry* and recording into it under the dispatcher's *modes*."""
        return VerifyRunnerPool(
            [self.runner(dispatcher_repo)], event_store=store, task_id=task_id,
            verify_cache_registry=registry, verify_cache_modes=modes,
        )

    async def _run(self, argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        assert argv[:2] == ['git', 'push'], argv
        return (0, '', '')

    async def _ssh_run(self, argv: list[str], *, stdin_head: bytes) -> tuple[int, str, str]:
        sent = SentVerify(argv[-1], stdin_head)
        self.sent.append(sent)
        workspace_git(self.checkout, 'checkout', '-q', '--detach', sent.sha)
        result = await self._verify(sent.subcommand, sent.sha, stdin_head.decode())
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
