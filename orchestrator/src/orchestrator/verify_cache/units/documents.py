"""The typed documents of the test-unit cache, and the vocabulary they share.

One loader per document of plans/verify-result-cache-prd-a8-recorded-runs.md A8.4: the session
(``df.verify-session/1``), the programs a pass builds (``df.verify-programs/1``), the build answer
(``df.verify-build/1``), the project's policy file (``df.verify-policy/1``, TOML), the session
report (``df.verify-report/1``), the recordings a session may replay from
(``df.verify-recordings/1``) and a pass as ``open`` saw it (``df.verify-pass/1``). Each refuses a
key it does not know, or a value it cannot type, with a DocumentError naming the document and the
field; loaded is that refusal, for a document whose type lives with its producer. The documents
dark-factory writes (session, build answer, report, recordings, pass) also have a dumper, so writer
and reader share one definition.
"""

from __future__ import annotations

import base64
import binascii
import json
import math
import tomllib
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final, TypeVar, cast

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.modes import VERIFY_ROLES, VerifyRole
from orchestrator.verify_cache.wire import typed_field, wire_fields

SESSION_SCHEMA: Final = 'df.verify-session/1'
PROGRAMS_SCHEMA: Final = 'df.verify-programs/1'
BUILD_SCHEMA: Final = 'df.verify-build/1'
POLICY_SCHEMA: Final = 'df.verify-policy/1'
REPORT_SCHEMA: Final = 'df.verify-report/1'
RECORDINGS_SCHEMA: Final = 'df.verify-recordings/1'
PASS_SCHEMA: Final = 'df.verify-pass/1'

#: The variables that hand a command its session (A8.4); never compared, so no policy row names them.
SESSION_VARIABLE_PREFIX: Final = 'DF_VERIFY_UNITS'

_E = TypeVar('_E', bound=StrEnum)
_T = TypeVar('_T')


class DocumentError(ValueError):
    """A document its loader refuses; the message names the document and the field."""


class TestUnitClass(StrEnum):
    """A family of test units (A8.0)."""

    __test__ = False

    RUST = 'rust'
    INFRA = 'infra'
    GUI = 'gui'


class ClassState(StrEnum):
    """Where the loop has a class (A8.6): observed only, or replaying."""

    LOG = 'log'
    ON = 'on'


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


class DivergenceKind(StrEnum):
    """Evidence that a recording was not the whole truth (A8.6's table)."""

    MISSED_INPUT = 'missed_input'
    UNSTABLE_RESULT = 'unstable_result'
    UNSTABLE_OBSERVATIONS = 'unstable_observations'
    WRONG_BUILD = 'wrong_build'
    SHARED_PATH = 'shared_path'
    UNCLASSIFIED = 'unclassified'


class TestUnitDecision(StrEnum):
    """What was decided for one unit: it replayed, it ran though in log it would have replayed, or it ran."""

    __test__ = False

    REPLAY = 'replay'
    WOULD_REPLAY = 'would_replay'
    RUN = 'run'


class DecisionReason(StrEnum):
    """Why a unit replayed (``held``) or ran."""

    HELD = 'held'
    NO_RECORDING = 'no_recording'
    NOT_HELD = 'not_held'
    COMMAND_DIFFERS = 'command_differs'
    PINNED = 'pinned'
    FLAKE_DEBT = 'flake_debt'
    FLAKE_DEBT_UNREADABLE = 'flake_debt_unreadable'
    DRAWN = 'drawn'
    RETRY = 'retry'
    LATER_ATTEMPT = 'later_attempt'
    CANARY_FAILED = 'canary_failed'
    FAULT = 'fault'
    UNDECIDED = 'undecided'
    """No call decided it, and nothing in the session runs it anyway (decide.undecided): open was not
    called for its pass, or the decide call failed."""


class CommandPart(StrEnum):
    """A part of a unit's command that can differ from its recording's."""

    ARGV = 'argv'
    CWD = 'cwd'
    ENV = 'env'
    PROCESSORS = 'processors'
    AFFINITY = 'affinity'
    LIMITS = 'limits'


class TestUnitEnding(StrEnum):
    """How a unit ended; ``stopped`` is a stop by the runner."""

    __test__ = False

    PASSED = 'passed'
    FAILED = 'failed'
    STOPPED = 'stopped'
    REPLAYED = 'replayed'
    UNENDED = 'unended'
    """Entered and never ended: what a killed run leaves (R1)."""


class NotRecordedReason(StrEnum):
    """Why a unit that ran made no recording (R3 and A8.4's observation table)."""

    FAILED = 'failed'
    LATER_ATTEMPT = 'later_attempt'
    RETRY = 'retry'
    INCOMPLETE = 'incomplete'
    UNREADABLE_TRACE = 'unreadable_trace'
    LIVE = 'live'
    WROTE_OUTSIDE = 'wrote_outside'
    CHANGED_SINCE_START = 'changed_since_start'
    SHARED_PATH = 'shared_path'
    UNRESOLVED_PATH = 'unresolved_path'
    NO_BYTECODE_SOURCE = 'no_bytecode_source'
    NEVER_TRACE = 'never_trace'
    OFFLINE = 'offline'
    CANARY_FAILED = 'canary_failed'
    UNTRACED = 'untraced'
    """The unit ran without the tracer: none resolved, or strace could not be started."""
    FAULT = 'fault'
    """The collector could not read the unit's own files."""


class SessionEnding(StrEnum):
    """``closed``: the command called close; ``abandoned``: the collector ended when the command's process tree was gone."""

    CLOSED = 'closed'
    ABANDONED = 'abandoned'


class CanaryResult(StrEnum):
    NOT_DUE = 'not_due'
    PASSED = 'passed'
    FAILED = 'failed'


class ProgramsCall(StrEnum):
    """The call a programs document is sent to: ``open`` alone carries what the build made."""

    BEGIN = 'begin'
    OPEN = 'open'


def require_program_name(name: str, where: str) -> None:
    """ValueError unless *name* is ``<binary id>@<pass>`` (A8.4 Names)."""
    binary, at, build_pass = name.rpartition('@')
    if not (at and binary and build_pass) or '$' in name:
        raise ValueError(f"{where} {name!r} is not '<binary id>@<pass>' without '$'")


def rust_unit_id(program: str, test: str) -> str:
    """The id of *program*'s Rust unit *test*: ``<program>$<test>``."""
    require_program_name(program, 'program')
    if not test:
        raise ValueError(f'the test of a unit of {program!r} is empty')
    return f'{program}${test}'


def rust_unit_program(test_unit: str) -> str:
    """The program of the Rust unit *test_unit*, the inverse of rust_unit_id."""
    require_test_unit(TestUnitClass.RUST, test_unit, 'test_unit')
    return test_unit.partition('$')[0]


def require_test_unit(unit_class: TestUnitClass, test_unit: str, where: str) -> None:
    """ValueError unless *test_unit* names a unit of *unit_class*; a Rust unit is ``<program>$<test>``."""
    if not test_unit:
        raise ValueError(f'{where} is empty')
    if unit_class is not TestUnitClass.RUST:
        return
    program, dollar, test = test_unit.partition('$')
    if not (dollar and test):
        raise ValueError(f"{where} {test_unit!r} is not '<program>$<test>'")
    require_program_name(program, where)


class _Fields:
    """One wire object whose keys are exactly *required* and those of *optional* it has; typed reads name the field."""

    def __init__(
        self, raw: object, where: str, required: Collection[str], optional: Collection[str] = (),
    ) -> None:
        present = frozenset(optional) & raw.keys() if isinstance(raw, dict) else frozenset()
        self._fields = wire_fields(raw, frozenset(required) | present, where)
        self.where = where

    def has(self, name: str) -> bool:
        return name in self._fields

    def is_null(self, name: str) -> bool:
        return self._fields[name] is None

    def at(self, name: str) -> str:
        return f'{self.where}.{name}'

    def typed(self, name: str, kind: type[_T]) -> _T:
        return typed_field(self._fields, name, kind, self.where)

    def text(self, name: str) -> str:
        value = self.typed(name, str)
        if not value:
            raise ValueError(f'{self.at(name)} is empty')
        return value

    def optional_text(self, name: str) -> str | None:
        return None if self.is_null(name) else self.text(name)

    def flag(self, name: str) -> bool:
        return self.typed(name, bool)

    def integer(self, name: str) -> int:
        return self.typed(name, int)

    def number(self, name: str) -> float:
        value = self._fields[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f'{self.at(name)} must be a number, got {type(value).__name__} {value!r}')
        return float(value)

    def optional_number(self, name: str) -> float | None:
        return None if self.is_null(name) else self.number(name)

    def instant(self, name: str) -> datetime:
        value = datetime.fromisoformat(self.text(name))
        require_aware(self.at(name), value)
        return value

    def choice(self, name: str, kind: type[_E]) -> _E:
        return _member(kind, self.typed(name, str), self.at(name))

    def items(self, name: str) -> list[object]:
        return self.typed(name, list)

    def objects(self, name: str, decode: Callable[[object, str], _T]) -> tuple[_T, ...]:
        return tuple(decode(raw, f'{self.at(name)}[{index}]') for index, raw in enumerate(self.items(name)))

    def texts(self, name: str) -> tuple[str, ...]:
        """A list of distinct non-empty strings, in its order."""
        values = self.items(name)
        for index, value in enumerate(values):
            if not isinstance(value, str) or not value:
                raise TypeError(f'{self.at(name)}[{index}] must be a non-empty string, got {value!r}')
        return _distinct(cast(list[str], values), self.at(name))

    def mapping(self, name: str) -> dict[str, object]:
        return self.typed(name, dict)

    def text_map(self, name: str) -> Mapping[str, str]:
        mapping = self.mapping(name)
        for key, value in mapping.items():
            if not key or not isinstance(value, str):
                raise TypeError(f'{self.at(name)}[{key!r}] must be a string, got {value!r}')
        return MappingProxyType(cast(dict[str, str], mapping))

    def object(self, name: str, required: Collection[str], optional: Collection[str] = ()) -> _Fields:
        return _Fields(self._fields[name], self.at(name), required, optional)


def _member(kind: type[_E], value: str, where: str) -> _E:
    try:
        return kind(value)
    except ValueError:
        raise ValueError(f'{where} must be one of {[member.value for member in kind]}, got {value!r}') from None


def _distinct(values: Iterable[str], where: str) -> tuple[str, ...]:
    ordered = tuple(values)
    seen: set[str] = set()
    for value in ordered:
        if value in seen:
            raise ValueError(f'{where} names {value!r} twice')
        seen.add(value)
    return ordered


def _require_seconds(where: str, value: float | None) -> None:
    if value is not None and (not math.isfinite(value) or value < 0):
        raise ValueError(f'{where} must be a finite number of seconds >= 0, got {value!r}')


def _require_variable_name(where: str, name: str) -> None:
    if not name or '=' in name or '\0' in name:
        raise ValueError(f'{where} {name!r} is not a variable name')


# --- the parts a recording is made of ------------------------------------------------------------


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
        fields = _Fields(raw, where, ('kind', 'path', 'answer'))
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
            _require_variable_name('process_start.env', name)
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
        fields = _Fields(raw, where, ('env', 'cpus', 'affinity', 'limits'))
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
        fields = _Fields(raw, where, ('argv', 'cwd', 'start'))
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
        fields = _Fields(raw, where, ('start', 'files', 'facts'))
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
        fields = _Fields(raw, where, ('placeholder', 'content'))
        try:
            content = base64.b64decode(fields.typed('content', str), validate=True)
        except binascii.Error as exc:
            raise ValueError(f'{fields.at("content")} is not base64: {exc}') from None
        return cls(fields.text('placeholder'), content)


@dataclass(frozen=True)
class RecordedRun:
    """A recording as a session reports it (A8.0): one unit passed, with the code it ran (a list,
    one entry today: A8.7 decision 2), its command, its session's launch, everything it observed,
    its outputs, its CPU and wall time, and when it ran."""

    test_unit: str
    unit_class: TestUnitClass
    code: tuple[str, ...]
    command: TestUnitCommand
    launch: RecordedLaunch
    observations: tuple[Observation, ...]
    outputs: tuple[RecordedOutput, ...]
    cpu_seconds: float
    wall_seconds: float
    ran_at: datetime

    def __post_init__(self) -> None:
        require_test_unit(self.unit_class, self.test_unit, 'recording.test_unit')
        _require_seconds('recording.cpu_seconds', self.cpu_seconds)
        _require_seconds('recording.wall_seconds', self.wall_seconds)
        require_aware('recording.ran_at', self.ran_at)
        _distinct((output.placeholder for output in self.outputs), f'recording {self.test_unit!r} outputs')

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'code': list(self.code),
            'command': self.command.to_wire(), 'launch': self.launch.to_wire(),
            'observations': [observation.to_wire() for observation in self.observations],
            'outputs': [output.to_wire() for output in self.outputs],
            'cpu_seconds': self.cpu_seconds, 'wall_seconds': self.wall_seconds, 'ran_at': self.ran_at.isoformat(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'recording') -> RecordedRun:
        fields = _Fields(raw, where, (
            'test_unit', 'class', 'code', 'command', 'launch', 'observations', 'outputs',
            'cpu_seconds', 'wall_seconds', 'ran_at',
        ))
        return cls(
            test_unit=fields.text('test_unit'),
            unit_class=fields.choice('class', TestUnitClass),
            code=fields.texts('code'),
            command=TestUnitCommand.from_wire(fields.mapping('command'), fields.at('command')),
            launch=RecordedLaunch.from_wire(fields.mapping('launch'), fields.at('launch')),
            observations=fields.objects('observations', Observation.from_wire),
            outputs=fields.objects('outputs', RecordedOutput.from_wire),
            cpu_seconds=fields.number('cpu_seconds'),
            wall_seconds=fields.number('wall_seconds'),
            ran_at=fields.instant('ran_at'),
        )


@dataclass(frozen=True)
class RecordedBuild:
    """A build recording as a session reports it (A8.3 Builds): the content identity and the tests
    under *selection* that came out of the inputs read after the build."""

    program: str
    unit_class: TestUnitClass
    selection: str
    identity: str
    tests: tuple[str, ...]
    inputs: tuple[Observation, ...]
    input_env: Mapping[str, str | None]
    facts: Mapping[str, str]
    built_at: datetime

    def __post_init__(self) -> None:
        require_program_name(self.program, 'build.program')
        _distinct(self.tests, f'build {self.program!r} tests')
        _require_input_env(self.input_env, f'build {self.program!r} input_env')
        _require_packages_fact(self.facts, f'build {self.program!r} facts')
        require_aware('build.built_at', self.built_at)

    def to_wire(self) -> dict[str, Any]:
        return {
            'program': self.program, 'class': self.unit_class.value, 'selection': self.selection,
            'identity': self.identity,
            'tests': list(self.tests), 'inputs': [observation.to_wire() for observation in self.inputs],
            'input_env': dict(self.input_env), 'facts': dict(self.facts), 'built_at': self.built_at.isoformat(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'build') -> RecordedBuild:
        fields = _Fields(raw, where, (
            'program', 'class', 'selection', 'identity', 'tests', 'inputs', 'input_env', 'facts', 'built_at',
        ))
        return cls(
            program=fields.text('program'),
            unit_class=fields.choice('class', TestUnitClass),
            selection=fields.text('selection'),
            identity=fields.text('identity'),
            tests=fields.texts('tests'),
            inputs=fields.objects('inputs', Observation.from_wire),
            input_env=_input_env(fields, 'input_env'),
            facts=fields.text_map('facts'),
            built_at=fields.instant('built_at'),
        )


def _input_env(fields: _Fields, name: str) -> Mapping[str, str | None]:
    mapping = fields.mapping(name)
    _require_input_env(mapping, fields.at(name))
    return MappingProxyType(cast(dict[str, str | None], mapping))


def _require_input_env(env: Mapping[str, object], where: str) -> None:
    """A map of variable names to a value, or None for a variable that is unset."""
    for key, value in env.items():
        _require_variable_name(where, key)
        if value is not None and not isinstance(value, str):
            raise TypeError(f'{where}[{key!r}] must be a string or null, got {value!r}')


def _require_packages_fact(facts: Mapping[str, str], where: str) -> None:
    """A8.4 Features: which packages one cargo command selects changes its members' features."""
    if 'packages' not in facts:
        raise ValueError(f"{where} has no 'packages' fact ('workspace', or the exact list a -p command named)")


# --- df.verify-session/1 -------------------------------------------------------------------------


@dataclass(frozen=True)
class FlakeDebt:
    """The units in open flake debt; when the ledger could not be read nothing replays (R5)."""

    readable: bool
    units: frozenset[str]

    def __post_init__(self) -> None:
        if not self.readable and self.units:
            raise ValueError(f'flake_debt is unreadable but names units {sorted(self.units)}')


@dataclass(frozen=True)
class SpotCheck:
    """The spot check's share, a probability, and the seed of its draw (A8.6)."""

    share: float
    seed: str

    def __post_init__(self) -> None:
        if not 0 <= self.share <= 1:
            raise ValueError(f'spot_check.share must be within [0, 1], got {self.share}')


@dataclass(frozen=True)
class Session:
    """What only the dispatcher knows about one command's session (A8.4 The session)."""

    role: VerifyRole
    retry: bool
    warm_base: bool
    classes: Mapping[TestUnitClass, ClassState]
    pinned_units: frozenset[str]
    pinned_programs: frozenset[str]
    flake_debt: FlakeDebt
    spot_check: SpotCheck
    canary_due: bool
    stop_at: datetime
    recordings: str

    def __post_init__(self) -> None:
        if self.role not in VERIFY_ROLES:
            raise ValueError(f'session.role must be one of {list(VERIFY_ROLES)}, got {self.role!r}')
        require_aware('session.stop_at', self.stop_at)
        for program in self.pinned_programs:
            require_program_name(program, 'session.pinned_programs')

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': SESSION_SCHEMA, 'role': self.role, 'retry': self.retry, 'warm_base': self.warm_base,
            'classes': {unit_class.value: state.value for unit_class, state in self.classes.items()},
            'pinned_units': sorted(self.pinned_units), 'pinned_programs': sorted(self.pinned_programs),
            'flake_debt': {'readable': self.flake_debt.readable, 'units': sorted(self.flake_debt.units)},
            'spot_check': {'share': self.spot_check.share, 'seed': self.spot_check.seed},
            'canary_due': self.canary_due, 'stop_at': self.stop_at.isoformat(), 'recordings': self.recordings,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'session') -> Session:
        fields = _Fields(raw, where, (
            'schema', 'role', 'retry', 'warm_base', 'classes', 'pinned_units', 'pinned_programs',
            'flake_debt', 'spot_check', 'canary_due', 'stop_at', 'recordings',
        ))
        _require_schema(fields, SESSION_SCHEMA)
        role = fields.text('role')
        if role not in VERIFY_ROLES:
            raise ValueError(f'{fields.at("role")} must be one of {list(VERIFY_ROLES)}, got {role!r}')
        debt = fields.object('flake_debt', ('readable', 'units'))
        spot_check = fields.object('spot_check', ('share', 'seed'))
        return cls(
            role=cast(VerifyRole, role),
            retry=fields.flag('retry'),
            warm_base=fields.flag('warm_base'),
            classes=MappingProxyType({
                _member(TestUnitClass, name, fields.at('classes')):
                    _member(ClassState, state, f'{fields.at("classes")}[{name!r}]')
                for name, state in fields.text_map('classes').items()
            }),
            pinned_units=frozenset(fields.texts('pinned_units')),
            pinned_programs=frozenset(fields.texts('pinned_programs')),
            flake_debt=FlakeDebt(debt.flag('readable'), frozenset(debt.texts('units'))),
            spot_check=SpotCheck(spot_check.number('share'), spot_check.typed('seed', str)),
            canary_due=fields.flag('canary_due'),
            stop_at=fields.instant('stop_at'),
            recordings=fields.text('recordings'),
        )


def _require_schema(fields: _Fields, schema: str) -> None:
    found = fields.text('schema')
    if found != schema:
        raise ValueError(f'{fields.at("schema")} is {found!r}, expected {schema!r}')


# --- df.verify-programs/1 ------------------------------------------------------------------------


@dataclass(frozen=True)
class LaunchSpec:
    """What decides how a test is started, apart from the test (A8.4): files read by content, and facts."""

    files: tuple[str, ...]
    facts: Mapping[str, str]


@dataclass(frozen=True)
class BuildInputs:
    """What a program was built from, read after its build: files by content, directories by
    the names of every file under them, and variables (None: unset)."""

    files: tuple[str, ...]
    dirs: tuple[str, ...]
    env: Mapping[str, str | None]


@dataclass(frozen=True)
class BuiltProgram:
    """What ``open`` is told of a program that was built; without *inputs* it gets no build recording."""

    path: str
    tests: tuple[str, ...]
    inputs: BuildInputs | None


@dataclass(frozen=True)
class ProgramEntry:
    program: str
    selection: str
    facts: Mapping[str, str]
    built: BuiltProgram | None

    def __post_init__(self) -> None:
        require_program_name(self.program, 'programs.program')
        _require_packages_fact(self.facts, f'program {self.program!r} facts')


@dataclass(frozen=True)
class Programs:
    """The programs of one pass, as sent to ``begin`` (none built) or to ``open`` (each built)."""

    unit_class: TestUnitClass
    launch: LaunchSpec
    programs: tuple[ProgramEntry, ...]

    def __post_init__(self) -> None:
        _distinct((entry.program for entry in self.programs), 'programs')


_PROGRAM_KEYS: Final = ('program', 'selection', 'facts')
_BUILT_KEYS: Final = ('path', 'tests')
_INPUT_KEYS: Final = ('inputs', 'input_dirs', 'input_env')


def _program_entry(raw: object, where: str, call: ProgramsCall) -> ProgramEntry:
    required: tuple[str, ...] = _PROGRAM_KEYS
    if call is ProgramsCall.OPEN:
        has_inputs = isinstance(raw, dict) and any(key in raw for key in _INPUT_KEYS)
        required = (*required, *_BUILT_KEYS, *(_INPUT_KEYS if has_inputs else ()))
    fields = _Fields(raw, where, required)
    built = None
    if call is ProgramsCall.OPEN:
        inputs = None
        if fields.has('inputs'):
            inputs = BuildInputs(fields.texts('inputs'), fields.texts('input_dirs'), _input_env(fields, 'input_env'))
        built = BuiltProgram(fields.text('path'), fields.texts('tests'), inputs)
    return ProgramEntry(fields.text('program'), fields.text('selection'), fields.text_map('facts'), built)


def _programs(raw: object, call: ProgramsCall) -> Programs:
    fields = _Fields(raw, 'programs', ('schema', 'class', 'launch', 'programs'))
    _require_schema(fields, PROGRAMS_SCHEMA)
    launch = fields.object('launch', ('files', 'facts'))
    return Programs(
        unit_class=fields.choice('class', TestUnitClass),
        launch=LaunchSpec(launch.texts('files'), launch.text_map('facts')),
        programs=fields.objects('programs', lambda entry, where: _program_entry(entry, where, call)),
    )


# --- df.verify-build/1 ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProgramTests:
    """A program and the tests it holds."""

    program: str
    tests: tuple[str, ...]

    def __post_init__(self) -> None:
        require_program_name(self.program, 'program')
        _distinct(self.tests, f'program {self.program!r} tests')

    def to_wire(self) -> dict[str, Any]:
        return {'program': self.program, 'tests': list(self.tests)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'program') -> ProgramTests:
        fields = _Fields(raw, where, ('program', 'tests'))
        return cls(fields.text('program'), fields.texts('tests'))


@dataclass(frozen=True)
class BuildAnswer:
    """``begin``'s or ``open``'s answer: the programs to build, those left out with their tests,
    and, in log, what ``on`` would have left out."""

    build: tuple[str, ...]
    left_out: tuple[ProgramTests, ...]
    would_leave_out: tuple[ProgramTests, ...]

    def __post_init__(self) -> None:
        build = frozenset(_distinct(self.build, 'build_answer.build'))
        for name in build:
            require_program_name(name, 'build_answer.build')
        for entry in self.left_out:
            if entry.program in build:
                raise ValueError(f'build_answer.left_out names {entry.program!r}, which is also built')
        _distinct((entry.program for entry in self.left_out), 'build_answer.left_out')
        for entry in self.would_leave_out:
            if entry.program not in build:
                raise ValueError(f'build_answer.would_leave_out names {entry.program!r}, which is not built')

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': BUILD_SCHEMA, 'build': list(self.build),
            'left_out': [entry.to_wire() for entry in self.left_out],
            'would_leave_out': [entry.to_wire() for entry in self.would_leave_out],
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'build_answer') -> BuildAnswer:
        fields = _Fields(raw, where, ('schema', 'build', 'left_out', 'would_leave_out'))
        _require_schema(fields, BUILD_SCHEMA)
        return cls(
            fields.texts('build'),
            fields.objects('left_out', ProgramTests.from_wire),
            fields.objects('would_leave_out', ProgramTests.from_wire),
        )


# --- df.verify-policy/1 --------------------------------------------------------------------------


@dataclass(frozen=True)
class Owner:
    """Who will remove a row that can hide an input: a live task, or a ratification (INV-12)."""

    task: int | None = None
    ratification: str | None = None

    def __post_init__(self) -> None:
        if (self.task is None) == (self.ratification is None):
            raise ValueError(f'owner must name exactly one of task and ratification, got {self}')
        if self.task is not None and self.task < 1:
            raise ValueError(f'owner.task must be a task id >= 1, got {self.task}')
        if self.ratification is not None and not self.ratification:
            raise ValueError('owner.ratification is empty')


@dataclass(frozen=True)
class FixedVariable:
    name: str
    value: str
    reason: str


@dataclass(frozen=True)
class RemovedVariable:
    name: str
    reason: str


@dataclass(frozen=True)
class IgnoredPath:
    path: str
    reason: str


@dataclass(frozen=True)
class NeverTraced:
    unit: str
    reason: str
    owner: Owner


@dataclass(frozen=True)
class NeverBuildRecorded:
    program: str
    reason: str
    owner: Owner


@dataclass(frozen=True)
class Policy:
    """A project's policy file (A8.4 Policy): variables to fix or remove, paths to ignore, units
    never to trace, programs never to give a build recording, and the checkout's second roots."""

    fix: tuple[FixedVariable, ...] = ()
    remove: tuple[RemovedVariable, ...] = ()
    ignore: tuple[IgnoredPath, ...] = ()
    never_trace: tuple[NeverTraced, ...] = ()
    never_record_build: tuple[NeverBuildRecorded, ...] = ()
    second_roots: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        fixed = _distinct((row.name for row in self.fix), 'policy.fix')
        removed = _distinct((row.name for row in self.remove), 'policy.remove')
        for name in (*fixed, *removed):
            _require_variable_name('policy variable', name)
            if name.startswith(SESSION_VARIABLE_PREFIX):
                raise ValueError(f'policy names {name!r}, a session variable that run removes and never compares')
        if both := sorted(set(fixed) & set(removed)):
            raise ValueError(f'policy both fixes and removes {both}')
        _distinct((row.path for row in self.ignore), 'policy.ignore')
        _distinct((row.unit for row in self.never_trace), 'policy.never_trace')
        for program in _distinct((row.program for row in self.never_record_build), 'policy.never_record_build'):
            require_program_name(program, 'policy.never_record_build')
        for root in self.second_roots:
            if not root.startswith('/'):
                raise ValueError(f'policy.second_roots names {root!r}, which is not an absolute path')


_POLICY_ROWS: Final = ('fix', 'remove', 'ignore', 'never_trace', 'never_record_build')


def _owner(fields: _Fields) -> Owner:
    owner = fields.object('owner', (), ('task', 'ratification'))
    return Owner(
        task=owner.integer('task') if owner.has('task') else None,
        ratification=owner.typed('ratification', str) if owner.has('ratification') else None,
    )


def _policy_rows(fields: _Fields, name: str, decode: Callable[[_Fields], _T], keys: tuple[str, ...]) -> tuple[_T, ...]:
    if not fields.has(name):
        return ()
    return fields.objects(name, lambda raw, where: decode(_Fields(raw, where, keys)))


def _policy(raw: object) -> Policy:
    fields = _Fields(raw, 'policy', ('schema',), (*_POLICY_ROWS, 'second_roots'))
    _require_schema(fields, POLICY_SCHEMA)
    return Policy(
        fix=_policy_rows(fields, 'fix', lambda row: FixedVariable(
            row.text('name'), row.typed('value', str), row.text('reason')), ('name', 'value', 'reason')),
        remove=_policy_rows(fields, 'remove', lambda row: RemovedVariable(
            row.text('name'), row.text('reason')), ('name', 'reason')),
        ignore=_policy_rows(fields, 'ignore', lambda row: IgnoredPath(
            row.text('path'), row.text('reason')), ('path', 'reason')),
        never_trace=_policy_rows(fields, 'never_trace', lambda row: NeverTraced(
            row.text('unit'), row.text('reason'), _owner(row)), ('unit', 'reason', 'owner')),
        never_record_build=_policy_rows(fields, 'never_record_build', lambda row: NeverBuildRecorded(
            row.text('program'), row.text('reason'), _owner(row)), ('program', 'reason', 'owner')),
        second_roots=fields.texts('second_roots') if fields.has('second_roots') else (),
    )


# --- df.verify-report/1 --------------------------------------------------------------------------


@dataclass(frozen=True)
class Citation:
    """The recording a decision rests on, and the verify event that ran it (R2)."""

    recording_id: int
    evidence_event_id: int

    def __post_init__(self) -> None:
        if self.recording_id < 1 or self.evidence_event_id < 1:
            raise ValueError(f'a citation names ids >= 1, got {self}')

    def to_wire(self) -> dict[str, Any]:
        return {'recording_id': self.recording_id, 'evidence_event_id': self.evidence_event_id}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'cites') -> Citation:
        fields = _Fields(raw, where, ('recording_id', 'evidence_event_id'))
        return cls(fields.integer('recording_id'), fields.integer('evidence_event_id'))


_HOLDING: Final = frozenset({TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY})
#: The endings of a unit whose run gave its recording a verdict.
_CHECKING_ENDINGS: Final = frozenset({TestUnitEnding.PASSED, TestUnitEnding.FAILED})


@dataclass(frozen=True)
class TestUnitReport:
    """One unit of a session: what was decided and why, how it ended, its CPU and the tracer's,
    the recording that held (required for a replay or would-be replay; a unit that ran anyway,
    such as a drawn one, may cite it too) and the CPU of that recording's run, the parts of the
    command that differed from the recording's, the variables among them, and whether the cited
    recording is of no use to begin: it was made under this unit's launch, and the command differed."""

    __test__ = False

    test_unit: str
    unit_class: TestUnitClass
    decision: TestUnitDecision
    reason: DecisionReason
    ended: TestUnitEnding
    cpu_seconds: float | None
    tracer_cpu_seconds: float | None
    cites: Citation | None
    cited_cpu_seconds: float | None
    differing: tuple[CommandPart, ...]
    differed: tuple[str, ...]
    of_no_use_to_begin: bool = False

    def __post_init__(self) -> None:
        where = f'unit {self.test_unit!r}'
        require_test_unit(self.unit_class, self.test_unit, 'unit.test_unit')
        if (self.decision is TestUnitDecision.REPLAY) != (self.ended is TestUnitEnding.REPLAYED):
            raise ValueError(f'{where}: decision {self.decision} with ended {self.ended}; only a replay ends replayed')
        if (self.decision in _HOLDING) != (self.reason is DecisionReason.HELD):
            raise ValueError(f'{where}: decision {self.decision} with reason {self.reason}; held is the reason of '
                             'a replay or a would-be replay alone')
        if self.decision in _HOLDING and self.cites is None:
            raise ValueError(f'{where}: decision {self.decision} cites no recording')
        if (self.cites is None) != (self.cited_cpu_seconds is None):
            raise ValueError(f'{where}: cited_cpu_seconds is the CPU of the cited recording\'s run, so it is given '
                             'exactly when cites is')
        if self.ended is TestUnitEnding.REPLAYED and (self.cpu_seconds, self.tracer_cpu_seconds) != (None, None):
            raise ValueError(f'{where}: a replayed unit ran nothing, yet has cpu_seconds or tracer_cpu_seconds')
        if self.ended is TestUnitEnding.UNENDED and self.cpu_seconds is not None:
            raise ValueError(f'{where}: an unended unit has no cpu_seconds')
        if self.reason is DecisionReason.COMMAND_DIFFERS and (not self.differing or self.cites is None):
            raise ValueError(f'{where}: reason {self.reason} names the differing parts and cites the recording')
        if self.of_no_use_to_begin and self.reason is not DecisionReason.COMMAND_DIFFERS:
            raise ValueError(f'{where}: of_no_use_to_begin with reason {self.reason}; only a unit whose command '
                             f'differed, {DecisionReason.COMMAND_DIFFERS}, marks its recording')
        if self.differed and CommandPart.ENV not in self.differing:
            raise ValueError(f'{where}: differed names variables, yet differing does not name {CommandPart.ENV}')
        _require_seconds(f'{where} cpu_seconds', self.cpu_seconds)
        _require_seconds(f'{where} tracer_cpu_seconds', self.tracer_cpu_seconds)
        _require_seconds(f'{where} cited_cpu_seconds', self.cited_cpu_seconds)
        _distinct((part.value for part in self.differing), f'{where} differing')
        _distinct(self.differed, f'{where} differed')

    @property
    def ran(self) -> bool:
        """Whether a test process was started for it, rather than replayed."""
        return self.ended is not TestUnitEnding.REPLAYED

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'decision': self.decision.value,
            'reason': self.reason.value, 'ended': self.ended.value, 'cpu_seconds': self.cpu_seconds,
            'tracer_cpu_seconds': self.tracer_cpu_seconds,
            'cites': None if self.cites is None else self.cites.to_wire(),
            'cited_cpu_seconds': self.cited_cpu_seconds, 'differing': [part.value for part in self.differing],
            'differed': list(self.differed), 'of_no_use_to_begin': self.of_no_use_to_begin,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'unit') -> TestUnitReport:
        fields = _Fields(raw, where, (
            'test_unit', 'class', 'decision', 'reason', 'ended', 'cpu_seconds', 'tracer_cpu_seconds',
            'cites', 'cited_cpu_seconds', 'differing', 'differed', 'of_no_use_to_begin',
        ))
        cites = None if fields.is_null('cites') else fields.mapping('cites')
        return cls(
            test_unit=fields.text('test_unit'),
            unit_class=fields.choice('class', TestUnitClass),
            decision=fields.choice('decision', TestUnitDecision),
            reason=fields.choice('reason', DecisionReason),
            ended=fields.choice('ended', TestUnitEnding),
            cpu_seconds=fields.optional_number('cpu_seconds'),
            tracer_cpu_seconds=fields.optional_number('tracer_cpu_seconds'),
            cites=None if cites is None else Citation.from_wire(cites, fields.at('cites')),
            cited_cpu_seconds=fields.optional_number('cited_cpu_seconds'),
            differing=tuple(_member(CommandPart, part, fields.at('differing')) for part in fields.texts('differing')),
            differed=fields.texts('differed'),
            of_no_use_to_begin=fields.flag('of_no_use_to_begin'),
        )


@dataclass(frozen=True)
class Divergence:
    """One divergence (A8.6) and its traces, as names in the session directory, None where a trace does not exist.
    A wrong build's subject is the program; every other kind's is the unit."""

    kind: DivergenceKind
    subject: str
    unit_class: TestUnitClass
    recording_trace: str | None
    failing_trace: str | None

    def __post_init__(self) -> None:
        if self.kind is DivergenceKind.WRONG_BUILD:
            require_program_name(self.subject, 'a wrong build\'s subject')
        else:
            require_test_unit(self.unit_class, self.subject, f'a {self.kind} divergence\'s subject')

    def to_wire(self) -> dict[str, Any]:
        return {
            'kind': self.kind.value, 'subject': self.subject, 'class': self.unit_class.value,
            'recording_trace': self.recording_trace, 'failing_trace': self.failing_trace,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'divergence') -> Divergence:
        fields = _Fields(raw, where, ('kind', 'subject', 'class', 'recording_trace', 'failing_trace'))
        return cls(
            fields.choice('kind', DivergenceKind), fields.text('subject'), fields.choice('class', TestUnitClass),
            fields.optional_text('recording_trace'), fields.optional_text('failing_trace'),
        )


@dataclass(frozen=True)
class SessionReport:
    """A session's report (A8.4): complete only when its last field, *complete*, says so."""

    host: str
    ending: SessionEnding
    built: tuple[ProgramTests, ...]
    left_out: tuple[ProgramTests, ...]
    units: tuple[TestUnitReport, ...]
    recordings: tuple[RecordedRun, ...]
    builds: tuple[RecordedBuild, ...]
    not_recorded: Mapping[NotRecordedReason, int]
    divergences: tuple[Divergence, ...]
    drawn: tuple[str, ...]
    canary: CanaryResult
    complete: bool

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('report.host is empty')
        built = {entry.program for entry in self.built}
        _distinct((entry.program for entry in self.built), 'report.built')
        for program in _distinct((entry.program for entry in self.left_out), 'report.left_out'):
            if program in built:
                raise ValueError(f'report.left_out names {program!r}, which report.built names too')
        _distinct((unit.test_unit for unit in self.units), 'report.units')
        for reason, count in self.not_recorded.items():
            if count < 0:
                raise ValueError(f'report.not_recorded[{reason}] is {count}, below zero')

    @property
    def void(self) -> bool:
        """R1: a shared-path divergence voids the session, since a real run might have seen the change."""
        return any(divergence.kind is DivergenceKind.SHARED_PATH for divergence in self.divergences)

    @property
    def citations_of_no_use_to_begin(self) -> tuple[Citation, ...]:
        """The citations of the recordings begin must not use (A8.4 How a test is started): the cites
        of the units marking theirs."""
        return tuple(unit.cites for unit in self.units if unit.of_no_use_to_begin and unit.cites is not None)

    @property
    def checked(self) -> int:
        """How many units' recordings held and had their first attempt checked by a real run."""
        return sum(1 for unit in self.units
                   if unit.decision is TestUnitDecision.WOULD_REPLAY and unit.ended in _CHECKING_ENDINGS)

    @property
    def decided(self) -> Mapping[DecisionReason, int]:
        """How many units were decided for each reason."""
        return MappingProxyType(dict(Counter(unit.reason for unit in self.units)))

    @property
    def cpu_seconds(self) -> float:
        """The CPU of every unit that ran, where it is known."""
        return math.fsum(unit.cpu_seconds for unit in self.units if unit.cpu_seconds is not None)

    @property
    def tracer_cpu_seconds(self) -> float:
        """The tracer's CPU over every unit that ran, where it is known."""
        return math.fsum(unit.tracer_cpu_seconds for unit in self.units if unit.tracer_cpu_seconds is not None)

    @property
    def tracer_cpu_unknown(self) -> int:
        """How many units ran with no tracer CPU known."""
        return sum(1 for unit in self.units if unit.ran and unit.tracer_cpu_seconds is None)

    @property
    def saved_cpu_seconds(self) -> float:
        """The CPU of the cited recordings of every unit whose recording held: what replaying saves."""
        return math.fsum(unit.cited_cpu_seconds for unit in self.units
                         if unit.decision in _HOLDING and unit.cited_cpu_seconds is not None)

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': REPORT_SCHEMA, 'host': self.host, 'ending': self.ending.value,
            'built': [entry.to_wire() for entry in self.built],
            'left_out': [entry.to_wire() for entry in self.left_out],
            'units': [unit.to_wire() for unit in self.units],
            'recordings': [recording.to_wire() for recording in self.recordings],
            'builds': [build.to_wire() for build in self.builds],
            'not_recorded': {reason.value: count for reason, count in self.not_recorded.items()},
            'divergences': [divergence.to_wire() for divergence in self.divergences],
            'drawn': list(self.drawn), 'canary': self.canary.value,
            'complete': self.complete,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'report') -> SessionReport:
        if isinstance(raw, dict) and raw and list(raw)[-1] != 'complete':
            raise ValueError(f"{where}'s last key must be 'complete', got {list(raw)[-1]!r}")
        fields = _Fields(raw, where, (
            'schema', 'host', 'ending', 'built', 'left_out', 'units', 'recordings', 'builds', 'not_recorded',
            'divergences', 'drawn', 'canary', 'complete',
        ))
        _require_schema(fields, REPORT_SCHEMA)
        not_recorded = {}
        for reason, count in fields.mapping('not_recorded').items():
            at = f'{fields.at("not_recorded")}[{reason!r}]'
            if isinstance(count, bool) or not isinstance(count, int):
                raise TypeError(f'{at} must be a count, got {count!r}')
            not_recorded[_member(NotRecordedReason, reason, at)] = count
        return cls(
            host=fields.text('host'),
            ending=fields.choice('ending', SessionEnding),
            built=fields.objects('built', ProgramTests.from_wire),
            left_out=fields.objects('left_out', ProgramTests.from_wire),
            units=fields.objects('units', TestUnitReport.from_wire),
            recordings=fields.objects('recordings', RecordedRun.from_wire),
            builds=fields.objects('builds', RecordedBuild.from_wire),
            not_recorded=MappingProxyType(not_recorded),
            divergences=fields.objects('divergences', Divergence.from_wire),
            drawn=fields.texts('drawn'),
            canary=fields.choice('canary', CanaryResult),
            complete=fields.flag('complete'),
        )


# --- df.verify-pass/1 ----------------------------------------------------------------------------


@dataclass(frozen=True)
class SavedProgram:
    """One program of a saved pass: its name, absolute path, content identity (None when it could
    not be read), tests, and build recording."""

    program: str
    path: str
    identity: str | None
    tests: tuple[str, ...]
    build: RecordedBuild | None

    def to_wire(self) -> dict[str, Any]:
        return {
            'program': self.program, 'path': self.path, 'identity': self.identity, 'tests': list(self.tests),
            'build': None if self.build is None else self.build.to_wire(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'program') -> SavedProgram:
        fields = _Fields(raw, where, ('program', 'path', 'identity', 'tests', 'build'))
        return cls(
            program=fields.text('program'), path=fields.text('path'), identity=fields.optional_text('identity'),
            tests=fields.texts('tests'),
            build=None if fields.is_null('build') else RecordedBuild.from_wire(fields.mapping('build'), fields.at('build')),
        )


@dataclass(frozen=True)
class SavedPass:
    """A pass as open saw it: its class, the session's launch, and its programs."""

    unit_class: TestUnitClass
    launch: RecordedLaunch
    programs: tuple[SavedProgram, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': PASS_SCHEMA, 'class': self.unit_class.value, 'launch': self.launch.to_wire(),
            'programs': [program.to_wire() for program in self.programs],
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'pass') -> SavedPass:
        fields = _Fields(raw, where, ('schema', 'class', 'launch', 'programs'))
        _require_schema(fields, PASS_SCHEMA)
        return cls(
            unit_class=fields.choice('class', TestUnitClass),
            launch=RecordedLaunch.from_wire(fields.mapping('launch'), fields.at('launch')),
            programs=fields.objects('programs', SavedProgram.from_wire),
        )


# --- df.verify-recordings/1 ----------------------------------------------------------------------


@dataclass(frozen=True)
class CitedRun:
    """A live recording of the store, and the citation a decision resting on it gives. begin must not
    use one *of_no_use_to_begin*: its unit's command differed under an equal launch (A8.4 How a test
    is started)."""

    cites: Citation
    run: RecordedRun
    of_no_use_to_begin: bool = False

    def to_wire(self) -> dict[str, Any]:
        return {'cites': self.cites.to_wire(), 'run': self.run.to_wire(), 'of_no_use_to_begin': self.of_no_use_to_begin}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'run') -> CitedRun:
        fields = _Fields(raw, where, ('cites', 'run', 'of_no_use_to_begin'))
        return cls(Citation.from_wire(fields.mapping('cites'), fields.at('cites')),
                   RecordedRun.from_wire(fields.mapping('run'), fields.at('run')),
                   fields.flag('of_no_use_to_begin'))


@dataclass(frozen=True)
class CitedBuild:
    """A live build recording of the store, its id and the verify event that built it."""

    build_id: int
    evidence_event_id: int
    build: RecordedBuild

    def __post_init__(self) -> None:
        if self.build_id < 1 or self.evidence_event_id < 1:
            raise ValueError(f'a cited build names ids >= 1, got {self.build_id} and {self.evidence_event_id}')

    def to_wire(self) -> dict[str, Any]:
        return {'build_id': self.build_id, 'evidence_event_id': self.evidence_event_id, 'build': self.build.to_wire()}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'build') -> CitedBuild:
        fields = _Fields(raw, where, ('build_id', 'evidence_event_id', 'build'))
        return cls(fields.integer('build_id'), fields.integer('evidence_event_id'),
                   RecordedBuild.from_wire(fields.mapping('build'), fields.at('build')))


@dataclass(frozen=True)
class SessionRecordings:
    """The recordings a session may replay from: the store's live runs and builds when it began."""

    runs: tuple[CitedRun, ...]
    builds: tuple[CitedBuild, ...]
    _by_unit: Mapping[str, tuple[CitedRun, ...]] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        _distinct((str(run.cites.recording_id) for run in self.runs), 'recordings.runs recording_id')
        _distinct((str(build.build_id) for build in self.builds), 'recordings.builds build_id')
        by_unit: dict[str, list[CitedRun]] = {}
        for run in self.runs:
            by_unit.setdefault(run.run.test_unit, []).append(run)
        object.__setattr__(self, '_by_unit', MappingProxyType({
            unit: tuple(sorted(runs, key=lambda run: run.run.ran_at, reverse=True)) for unit, runs in by_unit.items()
        }))

    def runs_of(self, test_unit: str) -> tuple[CitedRun, ...]:
        """*test_unit*'s recordings, the most recent first, indexed once when the recordings are made."""
        return self._by_unit.get(test_unit, ())

    def to_wire(self) -> dict[str, Any]:
        return {'schema': RECORDINGS_SCHEMA, 'runs': [run.to_wire() for run in self.runs],
                'builds': [build.to_wire() for build in self.builds]}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'recordings') -> SessionRecordings:
        fields = _Fields(raw, where, ('schema', 'runs', 'builds'))
        _require_schema(fields, RECORDINGS_SCHEMA)
        return cls(fields.objects('runs', CitedRun.from_wire), fields.objects('builds', CitedBuild.from_wire))


# --- loading and dumping -------------------------------------------------------------------------


def loaded(document: str, parse: Callable[[], _T]) -> _T:
    """What *parse* decodes of *document*; a value it cannot type, or text that is not the
    document, raises DocumentError naming *document*."""
    try:
        return parse()
    except (TypeError, ValueError, RecursionError) as exc:
        raise DocumentError(f'{document}: {exc}') from exc


def load_session(text: str | bytes) -> Session:
    return loaded('session', lambda: Session.from_wire(json.loads(text)))


def load_programs(text: str | bytes, call: ProgramsCall) -> Programs:
    return loaded('programs', lambda: _programs(json.loads(text), call))


def load_build_answer(text: str | bytes) -> BuildAnswer:
    return loaded('build answer', lambda: BuildAnswer.from_wire(json.loads(text)))


def load_policy(text: str) -> Policy:
    return loaded('policy', lambda: _policy(tomllib.loads(text)))


def load_report(text: str | bytes) -> SessionReport:
    return loaded('report', lambda: SessionReport.from_wire(json.loads(text)))


def load_recordings(text: str | bytes) -> SessionRecordings:
    return loaded('recordings', lambda: SessionRecordings.from_wire(json.loads(text)))


def load_pass(text: str | bytes) -> SavedPass:
    return loaded('pass', lambda: SavedPass.from_wire(json.loads(text)))


def dump_session(session: Session) -> str:
    return json.dumps(session.to_wire())


def dump_build_answer(answer: BuildAnswer) -> str:
    return json.dumps(answer.to_wire())


def dump_report(report: SessionReport) -> str:
    return json.dumps(report.to_wire())


def dump_recordings(recordings: SessionRecordings) -> str:
    return json.dumps(recordings.to_wire())


def dump_pass(saved: SavedPass) -> str:
    return json.dumps(saved.to_wire(), sort_keys=True)
