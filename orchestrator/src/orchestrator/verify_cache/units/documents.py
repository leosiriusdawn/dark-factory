"""The typed documents of the test-unit cache, and the vocabulary they share.

One loader per document of plans/verify-result-cache-prd-a8-recorded-runs.md A8.4: the session
(``df.verify-session/1``), the programs a pass builds (``df.verify-programs/1``), the build answer
(``df.verify-build/1``), the project's policy file (``df.verify-policy/1``, TOML), the session
report (``df.verify-report/1``), the recordings a session may replay from
(``df.verify-recordings/1``) and a pass as ``open`` saw it (``df.verify-pass/1``). Each refuses a
key it does not know, or a value it cannot type, with a DocumentError naming the document and the
field; loaded is that refusal, for a document whose type lives with its producer. The documents
dark-factory writes (session, build answer, report, recordings, pass) also have a dumper, so writer
and reader share one definition. What a recording is made of is parts.py's: a document of
recordings holds one ``parts`` object, and its recordings name what they share there by number.
"""

from __future__ import annotations

import json
import math
import tomllib
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final, TypeAlias, TypeVar, cast

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.modes import VERIFY_ROLES, TestUnitClass, VerifyRole
from orchestrator.verify_cache.units.fields import (
    Fields,
    distinct,
    member,
    require_seconds,
    require_variable_name,
)
from orchestrator.verify_cache.units.parts import (
    ObservationKind,
    ObservationSet,
    PartsReader,
    PartsWriter,
    RecordedLaunch,
    RecordedOutput,
    TestUnitCommand,
)

SESSION_SCHEMA: Final = 'df.verify-session/1'
PROGRAMS_SCHEMA: Final = 'df.verify-programs/1'
BUILD_SCHEMA: Final = 'df.verify-build/1'
POLICY_SCHEMA: Final = 'df.verify-policy/1'
REPORT_SCHEMA: Final = 'df.verify-report/1'
RECORDINGS_SCHEMA: Final = 'df.verify-recordings/1'
PASS_SCHEMA: Final = 'df.verify-pass/1'

#: The variables that hand a command its session (A8.4); never compared, so no policy row names them.
SESSION_VARIABLE_PREFIX: Final = 'DF_VERIFY_UNITS'
#: Those variables: the client, the session directory, the classes on.
CLIENT_VARIABLE: Final = SESSION_VARIABLE_PREFIX
SESSION_VARIABLE: Final = f'{SESSION_VARIABLE_PREFIX}_SESSION'
ON_VARIABLE: Final = f'{SESSION_VARIABLE_PREFIX}_ON'
#: Names, by its pid, the process that started a client which has to end with it: the canary's (canary.py).
STARTER_VARIABLE: Final = f'{SESSION_VARIABLE_PREFIX}_STARTER'
#: How long after its command's own limit a session's stop_at comes, for writing the session and for
#: killing the command.
STOP_MARGIN_SECONDS: Final = 60.0

_T = TypeVar('_T')


class DocumentError(ValueError):
    """A document its loader refuses; the message names the document and the field."""


class ClassState(StrEnum):
    """Where the loop has a class (A8.6): observed only, or replaying."""

    LOG = 'log'
    ON = 'on'


class DivergenceKind(StrEnum):
    """Evidence that a recording was not the whole truth (A8.6's table)."""

    MISSED_INPUT = 'missed_input'
    UNSTABLE_RESULT = 'unstable_result'
    UNSTABLE_OBSERVATIONS = 'unstable_observations'
    WRONG_BUILD = 'wrong_build'
    SHARED_PATH = 'shared_path'
    UNCLASSIFIED = 'unclassified'


class LaterRunOutcome(StrEnum):
    """How one of the runs of a unit that failed although its recording held ended (A8.6 The later
    runs). One stopped at its limit, or whose test never started, counts for neither side."""

    PASSED = 'passed'
    FAILED = 'failed'
    STOPPED = 'stopped'
    NOT_STARTED = 'not_started'


class TestUnitDecision(StrEnum):
    """What was decided for one unit: it replayed, it ran though in log it would have replayed, or it ran."""

    __test__ = False

    REPLAY = 'replay'
    WOULD_REPLAY = 'would_replay'
    RUN = 'run'


class DecisionReason(StrEnum):
    """Why a unit replayed (``held``) or ran."""

    HELD = 'held'
    CLASS_OFF = 'class_off'
    """Its class's switch is off, so the session does not list it: it runs, untraced and unrecorded."""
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


#: The reasons for which a unit runs although its recording may hold, and that recording is compared
#: with the run all the same (A8.6).
RUN_AND_COMPARED: Final = frozenset({DecisionReason.PINNED})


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
    CLASS_OFF = 'class_off'
    """Its class's switch is off: the session does not list the class."""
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


class CanaryState(StrEnum):
    """Where a session's canary is (A8.6 The canary). The dispatcher says it is due or not; the first
    call of a session it is due in runs it, and puts what came of it in its place. Still due in a
    report: no call ended it."""

    NOT_DUE = 'not_due'
    DUE = 'due'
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
    observations: ObservationSet
    outputs: tuple[RecordedOutput, ...]
    cpu_seconds: float
    wall_seconds: float
    ran_at: datetime

    def __post_init__(self) -> None:
        require_test_unit(self.unit_class, self.test_unit, 'recording.test_unit')
        require_seconds('recording.cpu_seconds', self.cpu_seconds)
        require_seconds('recording.wall_seconds', self.wall_seconds)
        require_aware('recording.ran_at', self.ran_at)
        distinct((output.placeholder for output in self.outputs), f'recording {self.test_unit!r} outputs')

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'code': list(self.code),
            'command': parts.command(self.command), 'launch': parts.launch(self.launch),
            'observations': parts.observations(self.observations),
            'outputs': [output.to_wire() for output in self.outputs],
            'cpu_seconds': self.cpu_seconds, 'wall_seconds': self.wall_seconds, 'ran_at': self.ran_at.isoformat(),
        }

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'recording') -> RecordedRun:
        fields = Fields(raw, where, (
            'test_unit', 'class', 'code', 'command', 'launch', 'observations', 'outputs',
            'cpu_seconds', 'wall_seconds', 'ran_at',
        ))
        return cls(
            test_unit=fields.text('test_unit'),
            unit_class=fields.choice('class', TestUnitClass),
            code=fields.texts('code'),
            command=parts.command(fields.mapping('command'), fields.at('command')),
            launch=parts.launch(fields.integer('launch'), fields.at('launch')),
            observations=parts.observations(fields.integer('observations'), fields.at('observations')),
            outputs=fields.objects('outputs', RecordedOutput.from_wire),
            cpu_seconds=fields.number('cpu_seconds'),
            wall_seconds=fields.number('wall_seconds'),
            ran_at=fields.instant('ran_at'),
        )


@dataclass(frozen=True)
class BuildOutcome:
    """What came out of a build: the program's content identity, and its tests, in no order."""

    identity: str
    tests: frozenset[str]

    def to_wire(self) -> dict[str, Any]:
        return {'identity': self.identity, 'tests': sorted(self.tests)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'outcome') -> BuildOutcome:
        fields = Fields(raw, where, ('identity', 'tests'))
        return cls(fields.text('identity'), frozenset(fields.texts('tests')))


@dataclass(frozen=True)
class RecordedBuild:
    """A build recording as a session reports it (A8.3 Builds): the content identity and the tests
    under *selection* that came out of the inputs read after the build."""

    program: str
    unit_class: TestUnitClass
    selection: str
    identity: str
    tests: tuple[str, ...]
    inputs: ObservationSet
    input_env: Mapping[str, str | None]
    facts: Mapping[str, str]
    built_at: datetime

    def __post_init__(self) -> None:
        require_program_name(self.program, 'build.program')
        distinct(self.tests, f'build {self.program!r} tests')
        _require_input_env(self.input_env, f'build {self.program!r} input_env')
        _require_packages_fact(self.facts, f'build {self.program!r} facts')
        require_aware('build.built_at', self.built_at)

    @property
    def outcome(self) -> BuildOutcome:
        return BuildOutcome(self.identity, frozenset(self.tests))

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        return {
            'program': self.program, 'class': self.unit_class.value, 'selection': self.selection,
            'identity': self.identity,
            'tests': list(self.tests), 'inputs': parts.observations(self.inputs),
            'input_env': dict(self.input_env), 'facts': dict(self.facts), 'built_at': self.built_at.isoformat(),
        }

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'build') -> RecordedBuild:
        fields = Fields(raw, where, (
            'program', 'class', 'selection', 'identity', 'tests', 'inputs', 'input_env', 'facts', 'built_at',
        ))
        return cls(
            program=fields.text('program'),
            unit_class=fields.choice('class', TestUnitClass),
            selection=fields.text('selection'),
            identity=fields.text('identity'),
            tests=fields.texts('tests'),
            inputs=parts.observations(fields.integer('inputs'), fields.at('inputs')),
            input_env=_input_env(fields, 'input_env'),
            facts=fields.text_map('facts'),
            built_at=fields.instant('built_at'),
        )


def _input_env(fields: Fields, name: str) -> Mapping[str, str | None]:
    mapping = fields.mapping(name)
    _require_input_env(mapping, fields.at(name))
    return MappingProxyType(cast(dict[str, str | None], mapping))


def _require_input_env(env: Mapping[str, object], where: str) -> None:
    """A map of variable names to a value, or None for a variable that is unset."""
    for key, value in env.items():
        require_variable_name(where, key)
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
    """What only the dispatcher knows about one command's session (A8.4 The session). Its
    dispatcher_variables are those the dispatcher sets for this command alone: run removes them from
    every unit's start, as it removes the session's own, so no command or launch compares them. Its
    unobserved_classes are those of its classes the offline lane records (A8.5): their units run without
    the tracer here, and are decided as any other's."""

    role: VerifyRole
    retry: bool
    warm_base: bool
    classes: Mapping[TestUnitClass, ClassState]
    pinned_units: frozenset[str]
    pinned_programs: frozenset[str]
    flake_debt: FlakeDebt
    spot_check: SpotCheck
    canary: CanaryState
    stop_at: datetime
    recordings: str
    dispatcher_variables: frozenset[str] = frozenset()
    unobserved_classes: frozenset[TestUnitClass] = frozenset()

    def __post_init__(self) -> None:
        if self.role not in VERIFY_ROLES:
            raise ValueError(f'session.role must be one of {list(VERIFY_ROLES)}, got {self.role!r}')
        require_aware('session.stop_at', self.stop_at)
        for program in self.pinned_programs:
            require_program_name(program, 'session.pinned_programs')
        for name in self.dispatcher_variables:
            require_variable_name('session.dispatcher_variables', name)
        if unlisted := sorted(member.value for member in self.unobserved_classes - self.classes.keys()):
            raise ValueError(f'session.unobserved_classes names {unlisted}, which session.classes does not list')

    @property
    def runs_everything(self) -> DecisionReason | None:
        """Why this session builds and runs everything and records nothing, whatever it has recordings
        of; None when it does not."""
        if self.retry:
            return DecisionReason.RETRY
        return DecisionReason.CANARY_FAILED if self.canary is CanaryState.FAILED else None

    @property
    def command_ends_at(self) -> datetime:
        """When its command reaches its own limit."""
        return self.stop_at - timedelta(seconds=STOP_MARGIN_SECONDS)

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            'schema': SESSION_SCHEMA, 'role': self.role, 'retry': self.retry, 'warm_base': self.warm_base,
            'classes': {unit_class.value: state.value for unit_class, state in self.classes.items()},
            'pinned_units': sorted(self.pinned_units), 'pinned_programs': sorted(self.pinned_programs),
            'flake_debt': {'readable': self.flake_debt.readable, 'units': sorted(self.flake_debt.units)},
            'spot_check': {'share': self.spot_check.share, 'seed': self.spot_check.seed},
            'canary': self.canary.value, 'stop_at': self.stop_at.isoformat(), 'recordings': self.recordings,
        }
        if self.dispatcher_variables:
            wire['dispatcher_variables'] = sorted(self.dispatcher_variables)
        if self.unobserved_classes:
            wire['unobserved_classes'] = sorted(member.value for member in self.unobserved_classes)
        return wire

    @classmethod
    def from_wire(cls, raw: object, where: str = 'session') -> Session:
        fields = Fields(raw, where, (
            'schema', 'role', 'retry', 'warm_base', 'classes', 'pinned_units', 'pinned_programs',
            'flake_debt', 'spot_check', 'canary', 'stop_at', 'recordings',
        ), ('dispatcher_variables', 'unobserved_classes'))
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
                member(TestUnitClass, name, fields.at('classes')):
                    member(ClassState, state, f'{fields.at("classes")}[{name!r}]')
                for name, state in fields.text_map('classes').items()
            }),
            pinned_units=frozenset(fields.texts('pinned_units')),
            pinned_programs=frozenset(fields.texts('pinned_programs')),
            flake_debt=FlakeDebt(debt.flag('readable'), frozenset(debt.texts('units'))),
            spot_check=SpotCheck(spot_check.number('share'), spot_check.typed('seed', str)),
            canary=fields.choice('canary', CanaryState),
            stop_at=fields.instant('stop_at'),
            recordings=fields.text('recordings'),
            dispatcher_variables=frozenset(
                fields.texts('dispatcher_variables') if fields.has('dispatcher_variables') else (),
            ),
            unobserved_classes=frozenset(
                member(TestUnitClass, name, fields.at('unobserved_classes'))
                for name in (fields.texts('unobserved_classes') if fields.has('unobserved_classes') else ())
            ),
        )


def _require_schema(fields: Fields, schema: str) -> None:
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
        distinct((entry.program for entry in self.programs), 'programs')


_PROGRAM_KEYS: Final = ('program', 'selection', 'facts')
_BUILT_KEYS: Final = ('path', 'tests')
_INPUT_KEYS: Final = ('inputs', 'input_dirs', 'input_env')


def _program_entry(raw: object, where: str, call: ProgramsCall) -> ProgramEntry:
    required: tuple[str, ...] = _PROGRAM_KEYS
    if call is ProgramsCall.OPEN:
        has_inputs = isinstance(raw, dict) and any(key in raw for key in _INPUT_KEYS)
        required = (*required, *_BUILT_KEYS, *(_INPUT_KEYS if has_inputs else ()))
    fields = Fields(raw, where, required)
    built = None
    if call is ProgramsCall.OPEN:
        inputs = None
        if fields.has('inputs'):
            inputs = BuildInputs(fields.texts('inputs'), fields.texts('input_dirs'), _input_env(fields, 'input_env'))
        built = BuiltProgram(fields.text('path'), fields.texts('tests'), inputs)
    return ProgramEntry(fields.text('program'), fields.text('selection'), fields.text_map('facts'), built)


def _programs(raw: object, call: ProgramsCall) -> Programs:
    fields = Fields(raw, 'programs', ('schema', 'class', 'launch', 'programs'))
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
        distinct(self.tests, f'program {self.program!r} tests')

    def to_wire(self) -> dict[str, Any]:
        return {'program': self.program, 'tests': list(self.tests)}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'program') -> ProgramTests:
        fields = Fields(raw, where, ('program', 'tests'))
        return cls(fields.text('program'), fields.texts('tests'))


@dataclass(frozen=True)
class BuildAnswer:
    """``begin``'s or ``open``'s answer: the programs to build, those left out with their tests,
    and, in log, what ``on`` would have left out."""

    build: tuple[str, ...]
    left_out: tuple[ProgramTests, ...]
    would_leave_out: tuple[ProgramTests, ...]

    def __post_init__(self) -> None:
        build = frozenset(distinct(self.build, 'build_answer.build'))
        for name in build:
            require_program_name(name, 'build_answer.build')
        for entry in self.left_out:
            if entry.program in build:
                raise ValueError(f'build_answer.left_out names {entry.program!r}, which is also built')
        distinct((entry.program for entry in self.left_out), 'build_answer.left_out')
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
        fields = Fields(raw, where, ('schema', 'build', 'left_out', 'would_leave_out'))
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
        fixed = distinct((row.name for row in self.fix), 'policy.fix')
        removed = distinct((row.name for row in self.remove), 'policy.remove')
        for name in (*fixed, *removed):
            require_variable_name('policy variable', name)
            if name.startswith(SESSION_VARIABLE_PREFIX):
                raise ValueError(f'policy names {name!r}, a session variable that run removes and never compares')
        if both := sorted(set(fixed) & set(removed)):
            raise ValueError(f'policy both fixes and removes {both}')
        distinct((row.path for row in self.ignore), 'policy.ignore')
        distinct((row.unit for row in self.never_trace), 'policy.never_trace')
        for program in distinct((row.program for row in self.never_record_build), 'policy.never_record_build'):
            require_program_name(program, 'policy.never_record_build')
        for root in self.second_roots:
            if not root.startswith('/'):
                raise ValueError(f'policy.second_roots names {root!r}, which is not an absolute path')


_POLICY_ROWS: Final = ('fix', 'remove', 'ignore', 'never_trace', 'never_record_build')


def _owner(fields: Fields) -> Owner:
    owner = fields.object('owner', (), ('task', 'ratification'))
    return Owner(
        task=owner.integer('task') if owner.has('task') else None,
        ratification=owner.typed('ratification', str) if owner.has('ratification') else None,
    )


def _policy_rows(fields: Fields, name: str, decode: Callable[[Fields], _T], keys: tuple[str, ...]) -> tuple[_T, ...]:
    if not fields.has(name):
        return ()
    return fields.objects(name, lambda raw, where: decode(Fields(raw, where, keys)))


def _policy(raw: object) -> Policy:
    fields = Fields(raw, 'policy', ('schema',), (*_POLICY_ROWS, 'second_roots'))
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
        fields = Fields(raw, where, ('recording_id', 'evidence_event_id'))
        return cls(fields.integer('recording_id'), fields.integer('evidence_event_id'))


@dataclass(frozen=True)
class BuildCitation:
    """The build recording a program was left out on, and the verify event that built it (R2)."""

    build_id: int
    evidence_event_id: int

    def __post_init__(self) -> None:
        if self.build_id < 1 or self.evidence_event_id < 1:
            raise ValueError(f'a build citation names ids >= 1, got {self}')

    def to_wire(self) -> dict[str, Any]:
        return {'build_id': self.build_id, 'evidence_event_id': self.evidence_event_id}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'cites') -> BuildCitation:
        fields = Fields(raw, where, ('build_id', 'evidence_event_id'))
        return cls(fields.integer('build_id'), fields.integer('evidence_event_id'))


#: What a replay cites, and R2 backs: a unit its recording, a program left out its build recording.
ReplayCitation: TypeAlias = Citation | BuildCitation


@dataclass(frozen=True)
class LeftOutProgram:
    """A program that was not built, with its tests, and the build recording that says what they are."""

    program: str
    tests: tuple[str, ...]
    cites: BuildCitation

    def __post_init__(self) -> None:
        require_program_name(self.program, 'left_out.program')
        distinct(self.tests, f'left out {self.program!r} tests')

    def to_wire(self) -> dict[str, Any]:
        return {'program': self.program, 'tests': list(self.tests), 'cites': self.cites.to_wire()}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'left_out') -> LeftOutProgram:
        fields = Fields(raw, where, ('program', 'tests', 'cites'))
        return cls(fields.text('program'), fields.texts('tests'),
                   BuildCitation.from_wire(fields.mapping('cites'), fields.at('cites')))


@dataclass(frozen=True)
class Unheld:
    """The first thing in a unit's most recent recording that did not answer as it was stored: an
    observation, or, when the unit's code is no longer the recorded one, the program it ran."""

    kind: ObservationKind
    path: str

    def to_wire(self) -> dict[str, Any]:
        return {'kind': self.kind.value, 'path': self.path}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'unheld') -> Unheld:
        fields = Fields(raw, where, ('kind', 'path'))
        return cls(fields.choice('kind', ObservationKind), fields.text('path'))


_HOLDING: Final = frozenset({TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY})
#: The endings of a unit whose run gave its recording a verdict.
_CHECKING_ENDINGS: Final = frozenset({TestUnitEnding.PASSED, TestUnitEnding.FAILED})


@dataclass(frozen=True)
class TestUnitReport:
    """One unit of a session: what was decided and why, how it ended, its CPU and the tracer's,
    the recording that held (required for a replay or would-be replay; a unit that ran anyway,
    such as a drawn one, may cite it too) and the CPU of that recording's run, the parts of the
    command that differed from the recording's, the variables among them, whether the cited
    recording is of no use to begin: it was made under this unit's launch, and the command differed;
    and for a unit whose recording no longer held, what first kept it from holding."""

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
    unheld: Unheld | None = None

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
        if (self.unheld is not None) != (self.reason is DecisionReason.NOT_HELD):
            raise ValueError(f'{where}: reason {self.reason} with unheld {self.unheld}; what kept a recording from '
                             f'holding is given exactly for {DecisionReason.NOT_HELD}')
        if self.differed and CommandPart.ENV not in self.differing:
            raise ValueError(f'{where}: differed names variables, yet differing does not name {CommandPart.ENV}')
        require_seconds(f'{where} cpu_seconds', self.cpu_seconds)
        require_seconds(f'{where} tracer_cpu_seconds', self.tracer_cpu_seconds)
        require_seconds(f'{where} cited_cpu_seconds', self.cited_cpu_seconds)
        distinct((part.value for part in self.differing), f'{where} differing')
        distinct(self.differed, f'{where} differed')

    @property
    def ran(self) -> bool:
        """Whether a test process was started for it, rather than replayed."""
        return self.ended is not TestUnitEnding.REPLAYED

    @property
    def checked(self) -> bool:
        """Whether a real run gave its held recording a verdict: a would-be replay's, or that of a unit
        that ran for a reason that is compared all the same and whose command was the recording's."""
        compared = self.decision is TestUnitDecision.WOULD_REPLAY or (
            self.reason in RUN_AND_COMPARED and self.cites is not None)
        return compared and self.ended in _CHECKING_ENDINGS

    @property
    def saved_cpu_seconds(self) -> float:
        """What its held recording saves: the CPU of that recording's run when it replayed, or in log would
        have; nothing when it ran for any other reason."""
        return self.cited_cpu_seconds or 0.0 if self.decision in _HOLDING else 0.0

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'decision': self.decision.value,
            'reason': self.reason.value, 'ended': self.ended.value, 'cpu_seconds': self.cpu_seconds,
            'tracer_cpu_seconds': self.tracer_cpu_seconds,
            'cites': None if self.cites is None else self.cites.to_wire(),
            'cited_cpu_seconds': self.cited_cpu_seconds, 'differing': [part.value for part in self.differing],
            'differed': list(self.differed), 'of_no_use_to_begin': self.of_no_use_to_begin,
            'unheld': None if self.unheld is None else self.unheld.to_wire(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'unit') -> TestUnitReport:
        fields = Fields(raw, where, (
            'test_unit', 'class', 'decision', 'reason', 'ended', 'cpu_seconds', 'tracer_cpu_seconds',
            'cites', 'cited_cpu_seconds', 'differing', 'differed', 'of_no_use_to_begin', 'unheld',
        ))
        cites = None if fields.is_null('cites') else fields.mapping('cites')
        unheld = None if fields.is_null('unheld') else fields.mapping('unheld')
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
            differing=tuple(member(CommandPart, part, fields.at('differing')) for part in fields.texts('differing')),
            differed=fields.texts('differed'),
            of_no_use_to_begin=fields.flag('of_no_use_to_begin'),
            unheld=None if unheld is None else Unheld.from_wire(unheld, fields.at('unheld')),
        )


@dataclass(frozen=True)
class OutcomesDiffer:
    """What came out of the build a recording is of, and of the build of the same inputs made now."""

    recorded: BuildOutcome
    built: BuildOutcome

    def __post_init__(self) -> None:
        if self.recorded == self.built:
            raise ValueError(f'outcomes are the same, {self.recorded.identity!r} with {len(self.recorded.tests)} tests')

    def to_wire(self) -> dict[str, Any]:
        return {'recorded': self.recorded.to_wire(), 'built': self.built.to_wire()}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'outcomes') -> OutcomesDiffer:
        fields = Fields(raw, where, ('recorded', 'built'))
        return cls(*(BuildOutcome.from_wire(fields.mapping(side), fields.at(side)) for side in ('recorded', 'built')))

    @classmethod
    def of(cls, fields: Fields) -> OutcomesDiffer | None:
        """The ``outcomes`` of a document's *fields*, which only a wrong build has."""
        return cls.from_wire(fields.mapping('outcomes'), fields.at('outcomes')) if fields.has('outcomes') else None


@dataclass(frozen=True)
class Divergence:
    """One divergence (A8.6): its kind, a working label, beside the evidence it was read from, which
    no kind is refused for. That is what the held recording observed and what the run did, each None
    where there is no recording or no run, and how each later run ended. A wrong build's subject is
    the program; every other kind's is the unit. What a wrong build's sides observed are the inputs of
    the two builds, and it alone carries their outcomes."""

    kind: DivergenceKind
    subject: str
    unit_class: TestUnitClass
    recorded_observations: ObservationSet | None
    run_observations: ObservationSet | None
    later_runs: tuple[LaterRunOutcome, ...] = ()
    outcomes: OutcomesDiffer | None = None

    def __post_init__(self) -> None:
        if self.kind is DivergenceKind.WRONG_BUILD:
            require_program_name(self.subject, 'a wrong build\'s subject')
            return
        require_test_unit(self.unit_class, self.subject, f'a {self.kind} divergence\'s subject')
        if self.outcomes is not None:
            raise ValueError(f'a {self.kind} divergence of {self.subject!r} carries the outcomes of builds')

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        wire: dict[str, Any] = {
            'kind': self.kind.value, 'subject': self.subject, 'class': self.unit_class.value,
            'recorded_observations': _numbered_set(self.recorded_observations, parts),
            'run_observations': _numbered_set(self.run_observations, parts),
            'later_runs': [outcome.value for outcome in self.later_runs],
        }
        if self.outcomes is not None:
            wire['outcomes'] = self.outcomes.to_wire()
        return wire

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'divergence') -> Divergence:
        fields = Fields(raw, where, (
            'kind', 'subject', 'class', 'recorded_observations', 'run_observations', 'later_runs',
        ), ('outcomes',))
        return cls(
            fields.choice('kind', DivergenceKind), fields.text('subject'), fields.choice('class', TestUnitClass),
            _named_set(fields, 'recorded_observations', parts), _named_set(fields, 'run_observations', parts),
            fields.objects('later_runs', _later_run_outcome), OutcomesDiffer.of(fields),
        )


def _numbered_set(observations: ObservationSet | None, parts: PartsWriter) -> int | None:
    return None if observations is None else parts.observations(observations)


def _named_set(fields: Fields, name: str, parts: PartsReader) -> ObservationSet | None:
    return None if fields.is_null(name) else parts.observations(fields.integer(name), fields.at(name))


def _later_run_outcome(raw: object, where: str) -> LaterRunOutcome:
    if not isinstance(raw, str):
        raise TypeError(f'{where} must be a string, got {raw!r}')
    return member(LaterRunOutcome, raw, where)


@dataclass(frozen=True)
class SessionReport:
    """A session's report (A8.4): complete only when its last field, *complete*, says so. Each test of a
    program left out is a unit that replayed, unless it was started all the same. The *checked_builds*
    are the built programs of which a build recording had held, so that what came out was compared."""

    host: str
    ending: SessionEnding
    built: tuple[ProgramTests, ...]
    left_out: tuple[LeftOutProgram, ...]
    units: tuple[TestUnitReport, ...]
    recordings: tuple[RecordedRun, ...]
    builds: tuple[RecordedBuild, ...]
    checked_builds: tuple[str, ...]
    not_recorded: Mapping[NotRecordedReason, int]
    divergences: tuple[Divergence, ...]
    drawn: tuple[str, ...]
    canary: CanaryState
    complete: bool

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('report.host is empty')
        built = {entry.program for entry in self.built}
        distinct((entry.program for entry in self.built), 'report.built')
        for program in distinct((entry.program for entry in self.left_out), 'report.left_out'):
            if program in built:
                raise ValueError(f'report.left_out names {program!r}, which report.built names too')
        for program in distinct(self.checked_builds, 'report.checked_builds'):
            if program not in built:
                raise ValueError(f'report.checked_builds names {program!r}, which report.built does not')
        distinct((unit.test_unit for unit in self.units), 'report.units')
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

    def units_with_reason(self, reason: DecisionReason) -> tuple[str, ...]:
        """The units whose decision was made for *reason*."""
        return tuple(unit.test_unit for unit in self.units if unit.reason is reason)

    @property
    def checked(self) -> int:
        """How many units' recordings held and had their first attempt checked by a real run."""
        return sum(1 for unit in self.units if unit.checked)

    @property
    def held_units(self) -> frozenset[str]:
        """The checked units whose recordings the run bore out: they passed, and no divergence names them."""
        diverged = {divergence.subject for divergence in self.divergences}
        return frozenset(unit.test_unit for unit in self.units
                         if unit.checked and unit.ended is TestUnitEnding.PASSED and unit.test_unit not in diverged)

    @property
    def held_programs(self) -> frozenset[str]:
        """The programs whose checked builds came out as recorded: no divergence names them."""
        return frozenset(self.checked_builds) - {divergence.subject for divergence in self.divergences}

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
        """saved_cpu_seconds_of every unit."""
        return self.saved_cpu_seconds_of(None)

    def saved_cpu_seconds_of(self, unit_class: TestUnitClass | None) -> float:
        """The recorded CPU of its units of *unit_class*, or of any for None, whose recordings held. Whether
        that was spared is its record's to say (saved_cpu_seconds in verify_record.py)."""
        return math.fsum(
            unit.saved_cpu_seconds for unit in self.units if unit_class is None or unit.unit_class is unit_class)

    def to_wire(self) -> dict[str, Any]:
        parts = PartsWriter()
        recordings = [recording.to_wire(parts) for recording in self.recordings]
        builds = [build.to_wire(parts) for build in self.builds]
        divergences = [divergence.to_wire(parts) for divergence in self.divergences]
        return {
            'schema': REPORT_SCHEMA, 'host': self.host, 'ending': self.ending.value,
            'built': [entry.to_wire() for entry in self.built],
            'left_out': [entry.to_wire() for entry in self.left_out],
            'units': [unit.to_wire() for unit in self.units],
            'parts': parts.to_wire(), 'recordings': recordings, 'builds': builds,
            'checked_builds': list(self.checked_builds),
            'not_recorded': {reason.value: count for reason, count in self.not_recorded.items()},
            'divergences': divergences,
            'drawn': list(self.drawn), 'canary': self.canary.value,
            'complete': self.complete,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'report') -> SessionReport:
        if isinstance(raw, dict) and raw and list(raw)[-1] != 'complete':
            raise ValueError(f"{where}'s last key must be 'complete', got {list(raw)[-1]!r}")
        fields = Fields(raw, where, (
            'schema', 'host', 'ending', 'built', 'left_out', 'units', 'parts', 'recordings', 'builds',
            'checked_builds', 'not_recorded', 'divergences', 'drawn', 'canary', 'complete',
        ))
        _require_schema(fields, REPORT_SCHEMA)
        parts = PartsReader(fields.mapping('parts'), fields.at('parts'))
        not_recorded = {}
        for reason, count in fields.mapping('not_recorded').items():
            at = f'{fields.at("not_recorded")}[{reason!r}]'
            if isinstance(count, bool) or not isinstance(count, int):
                raise TypeError(f'{at} must be a count, got {count!r}')
            not_recorded[member(NotRecordedReason, reason, at)] = count
        return cls(
            host=fields.text('host'),
            ending=fields.choice('ending', SessionEnding),
            built=fields.objects('built', ProgramTests.from_wire),
            left_out=fields.objects('left_out', LeftOutProgram.from_wire),
            units=fields.objects('units', TestUnitReport.from_wire),
            recordings=fields.objects('recordings', lambda run, at: RecordedRun.from_wire(run, parts, at)),
            builds=fields.objects('builds', lambda build, at: RecordedBuild.from_wire(build, parts, at)),
            checked_builds=fields.texts('checked_builds'),
            not_recorded=MappingProxyType(not_recorded),
            divergences=fields.objects('divergences', lambda entry, at: Divergence.from_wire(entry, parts, at)),
            drawn=fields.texts('drawn'),
            canary=fields.choice('canary', CanaryState),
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

    @property
    def outcome(self) -> BuildOutcome | None:
        """What came out of its build; None when it could not be read."""
        return None if self.identity is None else BuildOutcome(self.identity, frozenset(self.tests))

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        return {
            'program': self.program, 'path': self.path, 'identity': self.identity, 'tests': list(self.tests),
            'build': None if self.build is None else self.build.to_wire(parts),
        }

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'program') -> SavedProgram:
        fields = Fields(raw, where, ('program', 'path', 'identity', 'tests', 'build'))
        build = None if fields.is_null('build') else fields.mapping('build')
        return cls(
            program=fields.text('program'), path=fields.text('path'), identity=fields.optional_text('identity'),
            tests=fields.texts('tests'),
            build=None if build is None else RecordedBuild.from_wire(build, parts, fields.at('build')),
        )


@dataclass(frozen=True)
class SavedPass:
    """A pass as open saw it: its class, the session's launch, its programs, those of them whose builds
    open compared with recordings that had held, and the divergences open found (leave_out.py)."""

    unit_class: TestUnitClass
    launch: RecordedLaunch
    programs: tuple[SavedProgram, ...]
    checked_builds: tuple[str, ...] = ()
    divergences: tuple[Divergence, ...] = ()

    def to_wire(self) -> dict[str, Any]:
        parts = PartsWriter()
        launch, programs = parts.launch(self.launch), [program.to_wire(parts) for program in self.programs]
        divergences = [divergence.to_wire(parts) for divergence in self.divergences]
        return {
            'schema': PASS_SCHEMA, 'class': self.unit_class.value, 'parts': parts.to_wire(), 'launch': launch,
            'programs': programs, 'checked_builds': list(self.checked_builds), 'divergences': divergences,
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'pass') -> SavedPass:
        fields = Fields(raw, where, (
            'schema', 'class', 'parts', 'launch', 'programs', 'checked_builds', 'divergences',
        ))
        _require_schema(fields, PASS_SCHEMA)
        parts = PartsReader(fields.mapping('parts'), fields.at('parts'))
        return cls(
            unit_class=fields.choice('class', TestUnitClass),
            launch=parts.launch(fields.integer('launch'), fields.at('launch')),
            programs=fields.objects('programs', lambda program, at: SavedProgram.from_wire(program, parts, at)),
            checked_builds=fields.texts('checked_builds'),
            divergences=fields.objects('divergences', lambda entry, at: Divergence.from_wire(entry, parts, at)),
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

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        return {'cites': self.cites.to_wire(), 'run': self.run.to_wire(parts),
                'of_no_use_to_begin': self.of_no_use_to_begin}

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'run') -> CitedRun:
        fields = Fields(raw, where, ('cites', 'run', 'of_no_use_to_begin'))
        return cls(Citation.from_wire(fields.mapping('cites'), fields.at('cites')),
                   RecordedRun.from_wire(fields.mapping('run'), parts, fields.at('run')),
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

    @property
    def cites(self) -> BuildCitation:
        return BuildCitation(self.build_id, self.evidence_event_id)

    def to_wire(self, parts: PartsWriter) -> dict[str, Any]:
        return {'build_id': self.build_id, 'evidence_event_id': self.evidence_event_id,
                'build': self.build.to_wire(parts)}

    @classmethod
    def from_wire(cls, raw: object, parts: PartsReader, where: str = 'build') -> CitedBuild:
        fields = Fields(raw, where, ('build_id', 'evidence_event_id', 'build'))
        return cls(fields.integer('build_id'), fields.integer('evidence_event_id'),
                   RecordedBuild.from_wire(fields.mapping('build'), parts, fields.at('build')))


@dataclass(frozen=True)
class SessionRecordings:
    """The recordings a session may replay from: the store's live runs and builds when it began."""

    runs: tuple[CitedRun, ...]
    builds: tuple[CitedBuild, ...]
    _by_unit: Mapping[str, tuple[CitedRun, ...]] = field(init=False, repr=False, compare=False)
    _by_id: Mapping[int, CitedRun] = field(init=False, repr=False, compare=False)
    _builds_by_id: Mapping[int, CitedBuild] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        distinct((str(run.cites.recording_id) for run in self.runs), 'recordings.runs recording_id')
        distinct((str(build.build_id) for build in self.builds), 'recordings.builds build_id')
        by_unit: dict[str, list[CitedRun]] = {}
        for run in self.runs:
            by_unit.setdefault(run.run.test_unit, []).append(run)
        object.__setattr__(self, '_by_unit', MappingProxyType({
            unit: tuple(sorted(runs, key=lambda run: run.run.ran_at, reverse=True)) for unit, runs in by_unit.items()
        }))
        object.__setattr__(self, '_by_id', MappingProxyType({run.cites.recording_id: run for run in self.runs}))
        object.__setattr__(self, '_builds_by_id', MappingProxyType({build.build_id: build for build in self.builds}))

    def runs_of(self, test_unit: str) -> tuple[CitedRun, ...]:
        """*test_unit*'s recordings, the most recent first, indexed once when the recordings are made."""
        return self._by_unit.get(test_unit, ())

    def cited_run(self, recording_id: int) -> CitedRun | None:
        """The run of the recording *recording_id*, if this session has it."""
        return self._by_id.get(recording_id)

    def cited_build(self, build_id: int) -> CitedBuild | None:
        """The build recording *build_id*, if this session has it."""
        return self._builds_by_id.get(build_id)

    def to_wire(self) -> dict[str, Any]:
        parts = PartsWriter()
        runs = [run.to_wire(parts) for run in self.runs]
        builds = [build.to_wire(parts) for build in self.builds]
        return {'schema': RECORDINGS_SCHEMA, 'parts': parts.to_wire(), 'runs': runs, 'builds': builds}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'recordings') -> SessionRecordings:
        fields = Fields(raw, where, ('schema', 'parts', 'runs', 'builds'))
        _require_schema(fields, RECORDINGS_SCHEMA)
        parts = PartsReader(fields.mapping('parts'), fields.at('parts'))
        return cls(fields.objects('runs', lambda run, at: CitedRun.from_wire(run, parts, at)),
                   fields.objects('builds', lambda build, at: CitedBuild.from_wire(build, parts, at)))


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
