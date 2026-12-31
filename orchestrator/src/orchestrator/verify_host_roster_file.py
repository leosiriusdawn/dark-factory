"""Parser of the private verify-host roster file (plans/verify-host-roster-and-rented-trial-prd.md §6.3).

The roster names every remote verify host on this workstation and, per host,
the projects it verifies. Schema only lives here: remote path rules belong to
orchestrator.config.VerifyRunnerConfig, which every consumer validates through.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, ValidationError, field_validator

from orchestrator.operator_config_home import operator_config_dir
from orchestrator.roster_document import RosterDocumentError, read_roster_document, validation_text

ROSTER_FILE_ENV = 'ORCH_VERIFY_HOSTS_FILE'

Trust = Literal['probation', 'trusted']

_SHELL_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')

# The host_config key (an OrchestratorConfig field) naming the project's checkout on the host.
_HOST_PROJECT_ROOT_KEY = 'project_root'


class RosterFileError(ValueError):
    """The roster file cannot be read, or names no such host; the message names the file."""


def roster_file_path(env: Mapping[str, str]) -> Path:
    override = env.get(ROSTER_FILE_ENV)
    if override:
        return Path(override)
    config_dir = operator_config_dir(env)
    if config_dir is None:
        raise RosterFileError(
            f'cannot locate the verify-host roster: none of {ROSTER_FILE_ENV}, XDG_CONFIG_HOME and HOME is set'
        )
    return config_dir / 'verify-hosts.yaml'


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')


class RosterProject(_Frozen):
    git_remote: str
    config_path: str | None = None
    task_slots: int | None = Field(default=None, ge=0)
    trust: Trust = 'probation'
    disk_footprint_gib: int | None = Field(default=None, ge=0)
    min_free_disk_gib: int = Field(default=0, ge=0)
    host_config: dict[str, Any] = {}


class RosterHost(_Frozen):
    ssh_host: str
    df_checkout_path: str
    gate_checkouts_path: str | None = None
    enabled: bool = True
    watchdog_heartbeat_timeout_secs: float | None = None
    wrapper_env: dict[str, str] = {}
    waived: dict[str, str] = {}
    projects: dict[str, RosterProject]

    @field_validator('wrapper_env')
    @classmethod
    def _names_are_shell_identifiers(cls, wrapper_env: dict[str, str]) -> dict[str, str]:
        bad = sorted(name for name in wrapper_env if not _SHELL_NAME.fullmatch(name))
        if bad:
            raise ValueError(f'wrapper_env names must be shell identifiers, got {bad}')
        return wrapper_env

    @field_validator('waived')
    @classmethod
    def _reasons_are_one_non_blank_line(cls, waived: dict[str, str]) -> dict[str, str]:
        bad = sorted(
            requirement_id for requirement_id, reason in waived.items()
            if not reason.strip() or '\n' in reason or '\r' in reason
        )
        if bad:
            raise ValueError(f'waived reasons must be one non-blank line, got a bad reason for {bad}')
        return waived


@dataclass(frozen=True)
class RosterRunner:
    """One host's runner for one project; field names are VerifyRunnerConfig's plus the live pair."""

    name: str
    ssh_host: str
    git_remote: str
    config_path: str | None
    df_checkout_path: str
    gate_checkouts_path: str | None
    enabled: bool
    task_slots: int | None
    trust: Trust
    watchdog_heartbeat_timeout_secs: float | None = None
    project_checkout_path: str | None = None
    min_free_disk_gib: int = 0


class Roster(_Frozen):
    hosts: dict[str, RosterHost] = {}
    _source: Path | None = PrivateAttr(default=None)

    @classmethod
    def from_document(cls, document: object, source: Path) -> 'Roster':
        roster = cls.model_validate(document)
        roster._source = source
        return roster

    def runners_for_project(self, project_id: str) -> tuple[RosterRunner, ...]:
        return tuple(
            _runner(name, host, host.projects[project_id])
            for name, host in self.hosts.items()
            if project_id in host.projects
        )

    def host(self, name: str) -> RosterHost:
        try:
            return self.hosts[name]
        except KeyError:
            raise RosterFileError(
                f'{self._source}: no host {name!r} in the roster (hosts: {sorted(self.hosts)})'
            ) from None

    def host_configs(self, name: str) -> Mapping[str, Mapping[str, Any]]:
        return {project_id: project.host_config for project_id, project in self.host(name).projects.items()}


def _runner(name: str, host: RosterHost, project: RosterProject) -> RosterRunner:
    return RosterRunner(
        name=name,
        ssh_host=host.ssh_host,
        git_remote=project.git_remote,
        config_path=project.config_path,
        df_checkout_path=host.df_checkout_path,
        gate_checkouts_path=host.gate_checkouts_path,
        enabled=host.enabled,
        task_slots=project.task_slots,
        trust=project.trust,
        watchdog_heartbeat_timeout_secs=host.watchdog_heartbeat_timeout_secs,
        project_checkout_path=project.host_config.get(_HOST_PROJECT_ROOT_KEY),
        min_free_disk_gib=project.min_free_disk_gib,
    )


def load_roster(path: Path) -> Roster:
    """Parse the roster at *path*; an absent file is an empty roster, anything unreadable raises."""
    try:
        document = read_roster_document(path)
    except RosterDocumentError as exc:
        raise RosterFileError(str(exc)) from exc
    try:
        return Roster.from_document({} if document is None else document, path)
    except ValidationError as exc:
        raise RosterFileError(f'{path}: {validation_text(exc)}') from exc
