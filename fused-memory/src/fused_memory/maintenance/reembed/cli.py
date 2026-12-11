"""The re-embed engine's command line: one dispatch table of subcommands, each run over a RunContext.

Every subcommand takes ``--profile`` (a tracked profile name or a profile file); without one, the
run uses this process's config and environment, and its output says so on its first line.

Exit codes:
  0  the run finished and is clean
  1  the run finished but is not clean (an incomplete read, an unclassified container, a failed container)
  2  bad arguments
  3  the run could not finish; one JSON line names error_type and error

The target endpoint gets the key in REEMBED_API_KEY, or a placeholder when that is unset; never
OPENAI_API_KEY, which an operator shell usually holds and a non-OpenAI SPEC must not receive.
"""

from __future__ import annotations

import asyncio
import json
import os
from argparse import ArgumentParser, ArgumentTypeError, Namespace
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from shared.cli_boundary import LoudArgumentParser

from fused_memory.maintenance.reembed.census import run_census
from fused_memory.maintenance.reembed.context import RunContext, open_run_context
from fused_memory.maintenance.reembed.prepare import prepare_command_flow
from fused_memory.maintenance.reembed.profiles import (
    ProfileInvalid,
    ProfileNotFound,
    ReembedProfile,
    load_profile,
)
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecInvalid, SpecRefused

EXIT_CLEAN = 0
EXIT_NOT_CLEAN = 1
EXIT_BAD_ARGUMENTS = 2
EXIT_FAILED = 3

API_KEY_VARIABLE = 'REEMBED_API_KEY'
PLACEHOLDER_API_KEY = 'reembed-local-endpoint-no-key'
"""Sent when REEMBED_API_KEY is unset: a local endpoint ignores the key, but the client requires one."""

OpenContext = Callable[[ReembedProfile | None], AbstractAsyncContextManager[RunContext]]


@dataclass(frozen=True)
class Command:
    name: str
    help: str
    add_arguments: Callable[[ArgumentParser], None]
    run: Callable[[Namespace, OpenContext], Awaitable[int]]


def _exit_for(clean: bool) -> int:
    return EXIT_CLEAN if clean else EXIT_NOT_CLEAN


def _census_arguments(parser: ArgumentParser) -> None:
    parser.add_argument('--json', action='store_true', help='Print one JSON document instead of text.')


async def _run_census(args: Namespace, open_context: OpenContext) -> int:
    async with open_context(args.profile) as context:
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


def _prepare_arguments(parser: ArgumentParser) -> None:
    parser.add_argument(
        '--target', type=_spec, required=True,
        help='The target embedder SPEC as JSON: {"model": ..., "base_url": ..., "dims": ...}.',
    )
    parser.add_argument('--cache', type=Path, required=True, help='The cache file for this SPEC identity.')
    parser.add_argument('--batch-size', type=_positive_int, default=64, help='Texts per embedding request.')
    parser.add_argument('--concurrency', type=_positive_int, default=8, help='Embedding requests in flight.')


async def _run_prepare(args: Namespace, open_context: OpenContext) -> int:
    async with open_context(args.profile) as context:
        report = await prepare_command_flow(
            context, args.target, args.cache,
            api_key=os.environ.get(API_KEY_VARIABLE) or PLACEHOLDER_API_KEY,
            batch_size=args.batch_size, concurrency=args.concurrency,
        )
    print(report.render_text())
    return _exit_for(report.clean)


PREPARE = Command(
    'prepare', 'Embed every in-scope text the cache lacks against the target SPEC. Writes only the cache.',
    _prepare_arguments, _run_prepare,
)

COMMANDS: tuple[Command, ...] = (CENSUS, PREPARE)


def _profile(value: str) -> ReembedProfile:
    try:
        return load_profile(value)
    except (ProfileNotFound, ProfileInvalid) as exc:
        raise ArgumentTypeError(str(exc)) from exc


def build_parser() -> LoudArgumentParser:
    parser = LoudArgumentParser(
        prog='python -m fused_memory.maintenance.reembed',
        description='Re-embed every in-scope vector container with a target embedder.',
    )
    subcommands = parser.add_subparsers(dest='command', required=True)
    for command in COMMANDS:
        subparser = subcommands.add_parser(command.name, help=command.help, description=command.help)
        subparser.add_argument(
            '--profile', type=_profile, default=None,
            help="A tracked profile name or a profile file; default: this process's config and environment.",
        )
        command.add_arguments(subparser)
        subparser.set_defaults(run=command.run)
    return parser


def _error(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, SpecRefused):
        return exc.to_error_dict()
    return {'error_type': type(exc).__name__, 'error': str(exc)}


def main(argv: list[str] | None = None, *, open_context: OpenContext = open_run_context) -> int:
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else EXIT_BAD_ARGUMENTS
    try:
        return asyncio.run(args.run(args, open_context))
    except Exception as exc:  # the boundary: every failure becomes exit 3 and one error line
        print(json.dumps(_error(exc)))
        return EXIT_FAILED
