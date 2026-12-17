"""The re-embed engine's command line: one dispatch table of subcommands, each run over a RunContext.

Every subcommand takes ``--profile`` (a tracked profile name or a profile file). census and prepare
run without one on this process's config and environment, and their output says so on its first
line. backup and apply refuse to run without one, so the registry that scopes a store write never
comes from an operator shell's environment.

Exit codes:
  0  the run finished and is clean
  1  the run finished but is not clean (an incomplete read, an unclassified container, a failed container)
  2  bad arguments, including one a command refuses before opening anything; one JSON line names it
  3  the run could not finish; one JSON line names error_type and error

The target endpoint gets the key in REEMBED_API_KEY, or a placeholder when that is unset; never
OPENAI_API_KEY, which an operator shell usually holds and a non-OpenAI SPEC must not receive.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from argparse import ArgumentParser, ArgumentTypeError, Namespace
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from shared.cli_boundary import LoudArgumentParser

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.reembed.apply import ApplyReport, run_apply
from fused_memory.maintenance.reembed.backup import run_backup
from fused_memory.maintenance.reembed.backup_store import BackupStore
from fused_memory.maintenance.reembed.cache import EmbeddingCache
from fused_memory.maintenance.reembed.census import run_census
from fused_memory.maintenance.reembed.context import EngineStores, RunContext, open_run_context
from fused_memory.maintenance.reembed.prepare import prepare_command_flow
from fused_memory.maintenance.reembed.profiles import (
    ProfileInvalid,
    ProfileNotFound,
    ReembedProfile,
    ResolvedRegistry,
    load_profile,
)
from fused_memory.maintenance.reembed.sources import BackupSource, CacheSource, VectorSource
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient, SpecInvalid, SpecRefused

EXIT_CLEAN = 0
EXIT_NOT_CLEAN = 1
EXIT_BAD_ARGUMENTS = 2
EXIT_FAILED = 3

API_KEY_VARIABLE = 'REEMBED_API_KEY'
PLACEHOLDER_API_KEY = 'reembed-local-endpoint-no-key'
"""Sent when REEMBED_API_KEY is unset: a local endpoint ignores the key, but the client requires one."""

OpenContext = Callable[[ReembedProfile | None], AbstractAsyncContextManager[RunContext]]


class ApplyRunner(Protocol):
    async def __call__(
        self,
        config: FusedMemoryConfig,
        registry: ResolvedRegistry,
        stores: EngineStores,
        *,
        target: EmbedderSpec,
        backup: BackupStore,
        source: VectorSource,
        client: SpecClient,
    ) -> ApplyReport: ...


@dataclass(frozen=True)
class Seams:
    """What every command reaches the stores and the apply engine through: main's keyword arguments."""

    open_context: OpenContext
    run_apply: ApplyRunner


class ArgumentRefused(ValueError):
    """An argument the parser accepted but its command refuses before opening anything: exit 2."""


class BackupOutsideArtifactsDir(ArgumentRefused):
    def __init__(self, out: Path, artifacts_dir: Path) -> None:
        self.out = out
        self.artifacts_dir = artifacts_dir
        super().__init__(f'backup --out {out} is outside the profile artifacts dir {artifacts_dir}')


@dataclass(frozen=True)
class Command:
    name: str
    help: str
    add_arguments: Callable[[ArgumentParser], None]
    run: Callable[[Namespace, Seams], Awaitable[int]]
    requires_profile: bool = False


def _exit_for(clean: bool) -> int:
    return EXIT_CLEAN if clean else EXIT_NOT_CLEAN


def _target_api_key() -> str:
    return os.environ.get(API_KEY_VARIABLE) or PLACEHOLDER_API_KEY


def _census_arguments(parser: ArgumentParser) -> None:
    parser.add_argument('--json', action='store_true', help='Print one JSON document instead of text.')


async def _run_census(args: Namespace, seams: Seams) -> int:
    async with seams.open_context(args.profile) as context:
        census = await run_census(context.config, context.registry, context.stores)
    print(json.dumps(census.as_json(), indent=2) if args.json else census.render_text())
    return _exit_for(census.clean)


CENSUS = Command(
    'census', 'Report every in-scope container: vector widths, counts and completeness. Reads only.',
    _census_arguments, _run_census,
)


def _spec(text: str) -> EmbedderSpec:
    try:
        return EmbedderSpec.parse(text)
    except SpecInvalid as exc:
        raise ArgumentTypeError(str(exc)) from exc


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise ArgumentTypeError(f'must be at least 1, got {value}')
    return value


def _target_arguments(parser: ArgumentParser) -> None:
    parser.add_argument(
        '--target', type=_spec, required=True,
        help='The target embedder SPEC as JSON: {"model": ..., "base_url": ..., "dims": ...}.',
    )
    parser.add_argument('--batch-size', type=_positive_int, default=64, help='Texts per embedding request.')
    parser.add_argument('--concurrency', type=_positive_int, default=8, help='Embedding requests in flight.')


def _prepare_arguments(parser: ArgumentParser) -> None:
    _target_arguments(parser)
    parser.add_argument('--cache', type=Path, required=True, help='The cache file for this SPEC identity.')


async def _run_prepare(args: Namespace, seams: Seams) -> int:
    async with seams.open_context(args.profile) as context:
        report = await prepare_command_flow(
            context, args.target, args.cache,
            api_key=_target_api_key(), batch_size=args.batch_size, concurrency=args.concurrency,
        )
    print(report.render_text())
    return _exit_for(report.clean)


PREPARE = Command(
    'prepare', 'Embed every in-scope text the cache lacks against the target SPEC. Writes only the cache.',
    _prepare_arguments, _run_prepare,
)


def _backup_arguments(parser: ArgumentParser) -> None:
    parser.add_argument(
        '--out', type=Path, required=True,
        help="The backup file to write, inside the profile's artifacts dir; an existing file is refused.",
    )


def _artifact_path(profile: ReembedProfile, out: Path) -> Path:
    resolved = out.resolve()
    if not resolved.is_relative_to(profile.artifacts_dir.resolve()):
        raise BackupOutsideArtifactsDir(out, profile.artifacts_dir)
    return resolved


async def _run_backup(args: Namespace, seams: Seams) -> int:
    out = await asyncio.to_thread(_artifact_path, args.profile, args.out)
    async with seams.open_context(args.profile) as context:
        report = await run_backup(context.config, context.registry, context.stores, out=out)
    print(report.render_text())
    return EXIT_CLEAN


BACKUP = Command(
    'backup', 'Copy every in-scope and unrooted container into one complete restore point. Writes only the backup.',
    _backup_arguments, _run_backup, requires_profile=True,
)


def _apply_arguments(parser: ArgumentParser) -> None:
    _target_arguments(parser)
    parser.add_argument(
        '--backup', type=Path, required=True,
        help='A complete backup: the record set of every Qdrant write, and the restore source.',
    )
    parser.add_argument(
        '--cache', type=Path, default=None,
        help="A cache at the target identity to take vectors from; default: the backup's own vectors.",
    )


async def _open_source(cache: Path | None, backup: BackupStore, held: contextlib.ExitStack) -> VectorSource:
    if cache is None:
        return BackupSource(backup)
    return CacheSource(held.enter_context(await asyncio.to_thread(EmbeddingCache.open_existing, cache)))


async def _run_apply(args: Namespace, seams: Seams) -> int:
    with contextlib.ExitStack() as held:
        backup = held.enter_context(await asyncio.to_thread(BackupStore.open_existing, args.backup))
        source = await _open_source(args.cache, backup, held)
        async with SpecClient(
            args.target, api_key=_target_api_key(), batch_size=args.batch_size, concurrency=args.concurrency,
        ) as client, seams.open_context(args.profile) as context:
            report = await seams.run_apply(
                context.config, context.registry, context.stores,
                target=args.target, backup=backup, source=source, client=client,
            )
    print(report.render_text())
    return EXIT_CLEAN


APPLY = Command(
    'apply', "Rewrite every backed-up container's vectors at the target SPEC, from a cache or the backup itself.",
    _apply_arguments, _run_apply, requires_profile=True,
)

COMMANDS: tuple[Command, ...] = (CENSUS, PREPARE, BACKUP, APPLY)


def _profile(value: str) -> ReembedProfile:
    try:
        return load_profile(value)
    except (ProfileNotFound, ProfileInvalid) as exc:
        raise ArgumentTypeError(str(exc)) from exc


def _profile_help(required: bool) -> str:
    if required:
        return 'A tracked profile name or a profile file; required, so the registry never comes from this shell.'
    return "A tracked profile name or a profile file; default: this process's config and environment."


def build_parser() -> LoudArgumentParser:
    parser = LoudArgumentParser(
        prog='python -m fused_memory.maintenance.reembed',
        description='Re-embed every in-scope vector container with a target embedder.',
    )
    subcommands = parser.add_subparsers(dest='command', required=True)
    for command in COMMANDS:
        subparser = subcommands.add_parser(command.name, help=command.help, description=command.help)
        subparser.add_argument(
            '--profile', type=_profile, default=None, required=command.requires_profile,
            help=_profile_help(command.requires_profile),
        )
        command.add_arguments(subparser)
        subparser.set_defaults(run=command.run)
    return parser


def _error(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, SpecRefused):
        return exc.to_error_dict()
    return {'error_type': type(exc).__name__, 'error': str(exc)}


def main(
    argv: list[str] | None = None,
    *,
    open_context: OpenContext = open_run_context,
    run_apply: ApplyRunner = run_apply,
) -> int:
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else EXIT_BAD_ARGUMENTS
    try:
        return asyncio.run(args.run(args, Seams(open_context, run_apply)))
    except ArgumentRefused as exc:
        print(json.dumps(_error(exc)))
        return EXIT_BAD_ARGUMENTS
    except Exception as exc:  # the boundary: every failure becomes exit 3 and one error line
        print(json.dumps(_error(exc)))
        return EXIT_FAILED
