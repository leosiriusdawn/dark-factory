"""The parts a recording is made of (plans/verify-result-cache-prd-a8-recorded-runs.md A8.0): what a unit
observed, how its process and its session started it, its command, and the files it wrote.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, cast

from orchestrator.verify_cache.units.fields import Fields, require_variable_name


class ObservationKind(StrEnum):
    """The kinds of A8.4's observation table that a recording stores."""

    TRACKED = 'tracked'
    FILE = 'file'
    PROGRAM = 'program'
    ASKED = 'asked'
    ABSENT = 'absent'
    DIRECTORY = 'directory'
    BYTECODE = 'bytecode'
    DEVICE = 'device'
    TREE = 'tree'
    """The names and types of every entry beneath a directory: a build input directory."""


@dataclass(frozen=True)
class Observation:
    """One thing a run asked the system, and the answer it got. *answer* is compared only for
    equality; how each kind's answer is written is the observer's (leaf B's observations.py)."""

    kind: ObservationKind
    path: str
    answer: str

    def __post_init__(self) -> None:
        if not self.path:
            raise ValueError(f'observation of kind {self.kind} has an empty path')

    def to_wire(self) -> dict[str, Any]:
        return {'kind': self.kind.value, 'path': self.path, 'answer': self.answer}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'observation') -> Observation:
        fields = Fields(raw, where, ('kind', 'path', 'answer'))
        return cls(fields.choice('kind', ObservationKind), fields.text('path'), fields.typed('answer', str))


@dataclass(frozen=True)
class ProcessStart:
    """What a process starts with apart from its arguments: its environment, the processor count,
    its affinity (increasing CPU indices) and its resource limits as (soft, hard), None unlimited."""

    env: Mapping[str, str]
    cpus: int
    affinity: tuple[int, ...]
    limits: Mapping[str, tuple[int | None, int | None]]

    def __post_init__(self) -> None:
        for name in self.env:
            require_variable_name('process_start.env', name)
        if self.cpus < 1:
            raise ValueError(f'process_start.cpus must be >= 1, got {self.cpus}')
        if any(cpu < 0 for cpu in self.affinity) or list(self.affinity) != sorted(set(self.affinity)):
            raise ValueError(f'process_start.affinity must be increasing CPU indices, got {list(self.affinity)}')
        for name, pair in self.limits.items():
            if not name or any(bound is not None and bound < 0 for bound in pair):
                raise ValueError(f'process_start.limits[{name!r}] must be (soft, hard) >= 0 or None, got {pair}')

    def to_wire(self) -> dict[str, Any]:
        return {
            'env': dict(self.env), 'cpus': self.cpus, 'affinity': list(self.affinity),
            'limits': {name: list(pair) for name, pair in self.limits.items()},
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'process_start') -> ProcessStart:
        fields = Fields(raw, where, ('env', 'cpus', 'affinity', 'limits'))
        affinity = fields.items('affinity')
        if not all(isinstance(cpu, int) and not isinstance(cpu, bool) for cpu in affinity):
            raise TypeError(f'{fields.at("affinity")} must be a list of CPU indices, got {affinity!r}')
        return cls(
            env=fields.text_map('env'),
            cpus=fields.integer('cpus'),
            affinity=tuple(cast(list[int], affinity)),
            limits=MappingProxyType({
                name: _limit_pair(pair, f'{fields.at("limits")}[{name!r}]')
                for name, pair in fields.mapping('limits').items()
            }),
        )


def _limit_pair(raw: object, where: str) -> tuple[int | None, int | None]:
    if (
        not isinstance(raw, list) or len(raw) != 2
        or not all(bound is None or (isinstance(bound, int) and not isinstance(bound, bool)) for bound in raw)
    ):
        raise TypeError(f'{where} must be [soft, hard], each an integer or null, got {raw!r}')
    return raw[0], raw[1]


@dataclass(frozen=True)
class TestUnitCommand:
    """The command ``run`` started a unit with, and the directory it started in, outputs and the
    checkout as placeholders (A8.4 Environment, Outputs)."""

    __test__ = False

    argv: tuple[str, ...]
    cwd: str
    start: ProcessStart

    def __post_init__(self) -> None:
        if not self.argv:
            raise ValueError('command.argv is empty')
        if not self.cwd:
            raise ValueError('command.cwd is empty')

    def to_wire(self) -> dict[str, Any]:
        return {'argv': list(self.argv), 'cwd': self.cwd, 'start': self.start.to_wire()}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'command') -> TestUnitCommand:
        fields = Fields(raw, where, ('argv', 'cwd', 'start'))
        argv = fields.items('argv')
        if not all(isinstance(arg, str) for arg in argv):
            raise TypeError(f'{fields.at("argv")} must be a list of strings, got {argv!r}')
        return cls(
            tuple(cast(list[str], argv)), fields.text('cwd'),
            ProcessStart.from_wire(fields.mapping('start'), fields.at('start')),
        )


@dataclass(frozen=True)
class RecordedLaunch:
    """How the session that made a recording started its tests: the start ``begin`` was given,
    each launch file's content hash, and the launch facts (A8.4 How a test is started)."""

    start: ProcessStart
    files: Mapping[str, str]
    facts: Mapping[str, str]

    def to_wire(self) -> dict[str, Any]:
        return {'start': self.start.to_wire(), 'files': dict(self.files), 'facts': dict(self.facts)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'launch') -> RecordedLaunch:
        fields = Fields(raw, where, ('start', 'files', 'facts'))
        return cls(
            ProcessStart.from_wire(fields.mapping('start'), fields.at('start')),
            fields.text_map('files'), fields.text_map('facts'),
        )


@dataclass(frozen=True)
class RecordedOutput:
    """The content of one ``--output`` file, written again at a replay; *placeholder* stands for its path in the command."""

    placeholder: str
    content: bytes

    def to_wire(self) -> dict[str, Any]:
        return {'placeholder': self.placeholder, 'content': base64.b64encode(self.content).decode('ascii')}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'output') -> RecordedOutput:
        fields = Fields(raw, where, ('placeholder', 'content'))
        try:
            content = base64.b64decode(fields.typed('content', str), validate=True)
        except binascii.Error as exc:
            raise ValueError(f'{fields.at("content")} is not base64: {exc}') from None
        return cls(fields.text('placeholder'), content)
