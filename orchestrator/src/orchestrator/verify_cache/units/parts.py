"""The parts a recording is made of (plans/verify-result-cache-prd-a8-recorded-runs.md A8.0): what a unit
observed, how its process and its session started it, its command, and the files it wrote.

The units of a session repeat most of these: tests of one binary often observe the same thing, one
pass has one launch, and every start has nearly the same variables. So a document of many recordings
writes each distinct observation, set, launch and variable once, in the tables of a PartsWriter, and
names it by number; a PartsReader gives everyone who names a number the same object. A set written
by itself is named by its digest instead, which two writers arrive at alone.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from functools import cached_property
from types import MappingProxyType
from typing import Any, Final, Generic, TypeAlias, TypeVar, cast

from orchestrator.verify_cache.units.fields import Fields, canonical_json, require_variable_name

_T = TypeVar('_T')
#: How a start's variables are written, and read from the field that holds them: by themselves, or
#: as numbers of a document's variables.
WriteEnv: TypeAlias = Callable[[Mapping[str, str]], object]
ReadEnv: TypeAlias = Callable[[Fields, str], Mapping[str, str]]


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


class ObservationSet(tuple[Observation, ...]):
    """What one unit observed, or one program was built from: a tuple of observations that works
    out its hash and its digest once, since many recordings share it."""

    @classmethod
    def of(cls, observations: Iterable[Observation]) -> ObservationSet:
        """*observations* as a set: itself when it is one already."""
        return observations if isinstance(observations, cls) else cls(observations)

    @cached_property
    def _hash(self) -> int:
        return super().__hash__()

    def __hash__(self) -> int:
        return self._hash

    @cached_property
    def digest(self) -> str:
        """The sha256 of dump, which names the set wherever it is kept by itself."""
        return hashlib.sha256(self.dump().encode()).hexdigest()

    def dump(self) -> str:
        return canonical_json([observation.to_wire() for observation in self])

    @classmethod
    def load(cls, text: str, where: str) -> ObservationSet:
        raw = json.loads(text)
        if not isinstance(raw, list):
            raise TypeError(f'{where} must be a list of observations, got {type(raw).__name__}')
        return cls(Observation.from_wire(item, f'{where}[{index}]') for index, item in enumerate(raw))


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

    def __hash__(self) -> int:
        return hash((frozenset(self.env.items()), self.cpus, self.affinity, frozenset(self.limits.items())))

    def to_wire(self, write_env: WriteEnv = dict) -> dict[str, Any]:
        return {
            'env': write_env(self.env), 'cpus': self.cpus, 'affinity': list(self.affinity),
            'limits': {name: list(pair) for name, pair in self.limits.items()},
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'process_start', read_env: ReadEnv = Fields.text_map) -> ProcessStart:
        fields = Fields(raw, where, ('env', 'cpus', 'affinity', 'limits'))
        affinity = fields.items('affinity')
        if not all(isinstance(cpu, int) and not isinstance(cpu, bool) for cpu in affinity):
            raise TypeError(f'{fields.at("affinity")} must be a list of CPU indices, got {affinity!r}')
        return cls(
            env=read_env(fields, 'env'),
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

    def to_wire(self, write_env: WriteEnv = dict) -> dict[str, Any]:
        return {'argv': list(self.argv), 'cwd': self.cwd, 'start': self.start.to_wire(write_env)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'command', read_env: ReadEnv = Fields.text_map) -> TestUnitCommand:
        fields = Fields(raw, where, ('argv', 'cwd', 'start'))
        argv = fields.items('argv')
        if not all(isinstance(arg, str) for arg in argv):
            raise TypeError(f'{fields.at("argv")} must be a list of strings, got {argv!r}')
        return cls(
            tuple(cast(list[str], argv)), fields.text('cwd'),
            ProcessStart.from_wire(fields.mapping('start'), fields.at('start'), read_env),
        )


@dataclass(frozen=True)
class RecordedLaunch:
    """How the session that made a recording started its tests: the start ``begin`` was given,
    each launch file's content hash, and the launch facts (A8.4 How a test is started)."""

    start: ProcessStart
    files: Mapping[str, str]
    facts: Mapping[str, str]

    def __hash__(self) -> int:
        return hash((self.start, frozenset(self.files.items()), frozenset(self.facts.items())))

    def to_wire(self, write_env: WriteEnv = dict) -> dict[str, Any]:
        return {'start': self.start.to_wire(write_env), 'files': dict(self.files), 'facts': dict(self.facts)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'launch', read_env: ReadEnv = Fields.text_map) -> RecordedLaunch:
        fields = Fields(raw, where, ('start', 'files', 'facts'))
        return cls(
            ProcessStart.from_wire(fields.mapping('start'), fields.at('start'), read_env),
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


# --- the tables a document writes its repeated parts through ---------------------------------------

_TABLES: Final = ('observations', 'observation_sets', 'variables', 'launches')


class _Numbered(Generic[_T]):
    """Distinct values, each numbered when first seen."""

    def __init__(self) -> None:
        self._numbers: dict[_T, int] = {}

    def number(self, value: _T) -> int:
        return self._numbers.setdefault(value, len(self._numbers))

    def __iter__(self) -> Iterator[_T]:
        return iter(self._numbers)


class PartsWriter:
    """The parts of one document as it is written: each distinct one is numbered in first-seen order
    and written once, in the tables to_wire gives once everything that names them has been written."""

    def __init__(self) -> None:
        self._observations: _Numbered[Observation] = _Numbered()
        self._sets: _Numbered[ObservationSet] = _Numbered()
        self._variables: _Numbered[tuple[str, str]] = _Numbered()
        self._launches: _Numbered[RecordedLaunch] = _Numbered()

    def observations(self, observations: Iterable[Observation]) -> int:
        return self._sets.number(ObservationSet.of(observations))

    def launch(self, launch: RecordedLaunch) -> int:
        return self._launches.number(launch)

    def command(self, command: TestUnitCommand) -> dict[str, Any]:
        return command.to_wire(self._env)

    def _env(self, env: Mapping[str, str]) -> list[int]:
        return [self._variables.number(variable) for variable in env.items()]

    def to_wire(self) -> dict[str, Any]:
        sets = [[self._observations.number(observation) for observation in held] for held in self._sets]
        launches = [launch.to_wire(self._env) for launch in self._launches]
        return {
            'observations': [observation.to_wire() for observation in self._observations], 'observation_sets': sets,
            'variables': [list(variable) for variable in self._variables], 'launches': launches,
        }


class PartsReader:
    """The parts of one document as it is read: everyone who names a number gets one object. A
    number no table holds, or a malformed table entry, is refused naming the field."""

    def __init__(self, raw: object, where: str) -> None:
        fields = Fields(raw, where, _TABLES)
        observations = fields.objects('observations', Observation.from_wire)
        self._sets = fields.objects(
            'observation_sets', lambda numbers, at: ObservationSet(_each_named(observations, numbers, at)))
        self._variables = fields.objects('variables', _variable)
        self._launches = fields.objects('launches', lambda launch, at: RecordedLaunch.from_wire(launch, at, self._env))

    def observations(self, number: object, where: str) -> ObservationSet:
        return _named(self._sets, number, where)

    def launch(self, number: object, where: str) -> RecordedLaunch:
        return _named(self._launches, number, where)

    def command(self, raw: object, where: str) -> TestUnitCommand:
        return TestUnitCommand.from_wire(raw, where, self._env)

    def _env(self, fields: Fields, name: str) -> Mapping[str, str]:
        return MappingProxyType(dict(_each_named(self._variables, fields.items(name), fields.at(name))))


def _variable(raw: object, where: str) -> tuple[str, str]:
    if not isinstance(raw, list) or len(raw) != 2 or not all(isinstance(text, str) for text in raw):
        raise TypeError(f'{where} must be [name, value], got {raw!r}')
    return raw[0], raw[1]


def _each_named(table: Sequence[_T], numbers: object, where: str) -> Iterator[_T]:
    if not isinstance(numbers, list):
        raise TypeError(f'{where} must be a list of numbers, got {numbers!r}')
    return (_named(table, number, where) for number in numbers)


def _named(table: Sequence[_T], number: object, where: str) -> _T:
    """The entry of *table* that *number* names in the field *where*."""
    if isinstance(number, bool) or not isinstance(number, int):
        raise TypeError(f'{where} must be the number of a part, got {number!r}')
    if not 0 <= number < len(table):
        raise ValueError(f'{where} names part {number} of {len(table)}')
    return table[number]
