#!/usr/bin/env python3
"""What provision_agent_host.sh does for a host, read from the private agent-host roster.

The steps are the ids of orchestrator.agent_host_readiness.Requirement, the
table `orchestrator agent-host check` reports on. `render` writes host.env,
the roster's and this workstation's values as bash variables, and approved/, a
copy of the approved hooks and instruction files as they were read. It writes
nothing unless every value can be rendered, and reads no credential.

Usage:
  agent_host_plan.py steps [--titles]
  agent_host_plan.py render HOST --out DIR
"""

import argparse
import os
import shlex
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

# Bare sys.path calls, the one statement ruff's E402 lets an import follow.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import _checkout as _checkout
from orchestrator.agent_host_probe import (
    ApprovedFile,
    ApprovedFilesError,
    Unread,
    read_approved_files,
    read_cli_version,
)
from orchestrator.agent_host_readiness import Requirement
from orchestrator.agent_host_ssh import agent_ssh_options
from orchestrator.agent_hosts import AgentHost, AgentHostsError, load_agent_hosts
from orchestrator.gate_deployment import REMOTE_TOOL_PATH_PRELUDE
from verify_host_observe import observe_environment

MAX_APPROVED_FILE_BYTES = 2**20


class PlanError(ValueError):
    """This workstation cannot supply what the host is held to."""


@dataclass(frozen=True)
class _Plan:
    host_env: str
    approved: Mapping[str, bytes]


def _plan(host_name: str, env: Mapping[str, str]) -> _Plan:
    host = load_agent_hosts(env).host(host_name)
    cli_version = read_cli_version(env)
    if isinstance(cli_version, Unread):
        raise PlanError(f"no version of this workstation's provider CLI to match: {cli_version.reason}")
    source = Path(host.approved_files)
    approved = read_approved_files(source, only_approved=True)
    return _Plan(
        host_env=_host_env(host_name, host, cli_version, approved, env),
        approved={name: _content(source, name) for name in approved},
    )


def _content(source: Path, name: str) -> bytes:
    content = (source / name).read_bytes()
    if len(content) > MAX_APPROVED_FILE_BYTES:
        raise PlanError(f'{source / name} is {len(content)} bytes, over the limit of {MAX_APPROVED_FILE_BYTES}')
    return content


def _host_env(
    host_name: str, host: AgentHost, cli_version: str, approved: Mapping[str, ApprovedFile], env: Mapping[str, str],
) -> str:
    workstation = observe_environment(env)
    scalars = {
        'HOST_NAME': host_name,
        'SSH_HOST': host.ssh_host,
        'PRINCIPAL': host.principal,
        'MACHINE_ID': host.machine_id,
        'WORKER_ROOT': host.worker_root,
        'GATE_ROOT': host.gate_root,
        'GATE_SOURCE': host.gate_source,
        'TOOL_PATH_PRELUDE': REMOTE_TOOL_PATH_PRELUDE,
        'REF_CLI_VERSION': cli_version,
        'REF_UV_VERSION': workstation.uv_version or '',
        'REF_NODE_VERSION': workstation.node_version or '',
    }
    arrays = {
        'SSH_OPTS': agent_ssh_options(host_name, host),
        'PROJECT_IDS': tuple(host.projects),
        'TRUSTED_PROJECTS': host.trusted_projects,
        'WITHHELD_TRUST': tuple(
            f'hosts.{host_name}.projects.{project_id}.trust.{item}'
            for project_id, grant in host.projects.items() for item in grant.missing_trust
        ),
        'GIT_TARGETS': tuple(grant.git_target for grant in host.projects.values()),
        'REQUIRED_TOOLS': tuple(sorted({tool for grant in host.projects.values() for tool in grant.required_tools})),
        'APPROVED_FILES': tuple(approved),
        'APPROVED_MODES': tuple('755' if file.executable else '644' for file in approved.values()),
    }
    lines = [f'{name}={shlex.quote(value)}' for name, value in scalars.items()]
    lines += [f'{name}=({shlex.join(items)})' for name, items in arrays.items()]
    return '\n'.join(lines) + '\n'


def _write(plan: _Plan, out: Path) -> None:
    for name, content in plan.approved.items():
        path = out / 'approved' / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'host.env').write_text(plan.host_env)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    steps = commands.add_parser('steps', help='print the step ids, one per line, in order')
    steps.add_argument('--titles', action='store_true', help='print id<TAB>title per line')
    render = commands.add_parser('render', help='write host.env and the approved files')
    render.add_argument('host')
    render.add_argument('--out', type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == 'steps':
        print('\n'.join(f'{step}\t{step.heading}' if args.titles else step for step in Requirement))
        return 0
    try:
        plan = _plan(args.host, os.environ)
    except (AgentHostsError, ApprovedFilesError, PlanError, OSError) as exc:
        print(f'agent_host_plan: {exc}', file=sys.stderr)
        return 1
    _write(plan, args.out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
