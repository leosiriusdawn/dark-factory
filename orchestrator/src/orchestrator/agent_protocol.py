"""The wire protocol between the workstation and an agent worker, for one attempt.

``encode_frame`` writes one frame and ``FrameDecoder`` reads frames back from
whatever pieces a transport delivers; neither does any IO. ``Exchange`` is the
conversation about one attempt as either peer sees it, and accepts only the
frame that may come next.

A frame is a binary prefix (magic, version, schema fingerprint, two lengths),
a JSON control record and, for a ``Chunk`` only, raw bytes. The prefix settles
whether the peers speak the same protocol before anything else is read, so a
peer that differs is refused as such rather than for the first field it gets
wrong. Every refusal is a ``ProtocolViolation``: a code and the names of the
fields at fault, never a value from the wire.

Contract: ``plans/remote-agent-workers-prd.md`` §3.
"""

from __future__ import annotations

import dataclasses
import functools
import hashlib
import json
import math
import re
import struct
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import Annotated, Any, Final, Literal, NamedTuple, Self, TypeAlias, TypeVar

from pydantic import (
    AfterValidator,
    AwareDatetime,
    Field,
    JsonValue,
    SecretStr,
    SerializationInfo,
    TypeAdapter,
    ValidationError,
    field_serializer,
    model_validator,
)
from pydantic_core import PydanticSerializationError
from shared.cli_result import AgentResult, CliSubtype

from orchestrator.agent_execution import (
    AgentAttemptSpec,
    CommitSha,
    ContractRecord,
    NonBlank,
    ProtocolIdentity,
    RemotePins,
    Sha256Hex,
)

PROTOCOL_VERSION: Final = 1
"""Raise it when a frame keeps its shape but changes its meaning; ``protocol_identity`` sees any change of shape."""


# --- Refusals ----------------------------------------------------------------


class FaultCode(StrEnum):
    """Why a peer refused what it was sent."""

    MALFORMED = 'malformed'
    UNSUPPORTED_VERSION = 'unsupported_version'
    SCHEMA_DRIFT = 'schema_drift'
    OVERSIZE = 'oversize'
    TRUNCATED = 'truncated'
    DUPLICATE_KEY = 'duplicate_key'
    MISSING_FIELD = 'missing_field'
    INVALID_FIELD = 'invalid_field'
    BAD_ORDER = 'bad_order'
    MISMATCHED_IDENTITY = 'mismatched_identity'


_MAX_DETAIL: Final = 500


class ProtocolViolation(Exception):
    """A frame, or a stream, this side refuses. ``detail`` may be logged and sent back as a ``Fault``."""

    def __init__(self, code: FaultCode, detail: str) -> None:
        self.code = code
        self.detail = detail[:_MAX_DETAIL]
        super().__init__(f'{code.value}: {self.detail}')


@dataclass(frozen=True, kw_only=True)
class TransportPolicy:
    """What one peer accepts from the other: at most this many bytes, and at most this long a wait."""

    max_control_bytes: int = 16 * 2**20
    max_chunk_bytes: int = 2**20
    max_file_bytes: int = 256 * 2**20
    max_artifact_bytes: int = 2**30
    """All of one attempt's input files together, and all of its output files together."""
    heartbeat_secs: float = 10.0
    """How often a peer with nothing else to say says so with a ``Heartbeat``."""
    lease_secs: float = 30.0
    """How long a peer may be silent before the other gives its connection up; a worker's first answer has ``probe_secs``."""
    probe_secs: float = 45.0
    """How long a worker has to say where an attempt stands, and again to end one it was told to cancel.

    The first answer on a connection includes the time ssh takes to connect and the worker to start.
    """
    work_secs: float = 600.0
    """How long a worker has for anything else it is asked."""
    exit_grace_secs: float = 5.0
    """How long the ssh client of a closed connection has to end by itself, and then to be done with its stderr."""
    max_tool_calls: int = 8
    """How many of an agent's tool calls may wait for their answer at once."""

    def __post_init__(self) -> None:
        for name in ('max_control_bytes', 'max_chunk_bytes', 'max_file_bytes', 'max_artifact_bytes', 'max_tool_calls'):
            if getattr(self, name) < 1:
                raise ValueError(f'{name} must be at least 1, got {getattr(self, name)}')
        for name in ('heartbeat_secs', 'lease_secs', 'probe_secs', 'work_secs', 'exit_grace_secs'):
            if not (math.isfinite(getattr(self, name)) and getattr(self, name) > 0):
                raise ValueError(f'{name} must be a positive number of seconds, got {getattr(self, name)}')
        if self.lease_secs < 2 * self.heartbeat_secs:
            raise ValueError(
                f'lease_secs={self.lease_secs} is shorter than two heartbeats '
                f'(heartbeat_secs={self.heartbeat_secs}), so one late heartbeat would end it'
            )
        for name in ('max_control_bytes', 'max_chunk_bytes'):
            if getattr(self, name) > _MAX_LENGTH:
                raise ValueError(f'{name}={getattr(self, name)} does not fit the length field ({_MAX_LENGTH})')
        if not self.max_chunk_bytes <= self.max_file_bytes <= self.max_artifact_bytes:
            raise ValueError(
                f'max_chunk_bytes={self.max_chunk_bytes} <= max_file_bytes={self.max_file_bytes} <= '
                f'max_artifact_bytes={self.max_artifact_bytes} does not hold'
            )


# --- What frames are about ---------------------------------------------------


class RequestRef(ContractRecord):
    """The attempt a frame is about; an older generation of the same request is another attempt."""

    request_id: uuid.UUID
    generation: int = Field(ge=1)

    @classmethod
    def of(cls, spec: AgentAttemptSpec) -> Self:
        return cls(request_id=spec.identity.request_id, generation=pins_of(spec).generation)


def pins_of(spec: AgentAttemptSpec) -> RemotePins:
    """What *spec* pins another machine to; a ``ValueError`` for one that never leaves this machine."""
    if spec.pins is None:
        raise ValueError(f'attempt {spec.identity.request_id} is not pinned, so it can only run where it was prepared')
    return spec.pins


class WorkerIdentity(ContractRecord):
    """Who answered: the machine, its login, its boot and the factory code it runs."""

    machine_id: NonBlank
    principal: NonBlank
    boot_id: NonBlank
    factory_sha: CommitSha


class Side(StrEnum):
    CONTROLLER = 'controller'
    WORKER = 'worker'


class Phase(StrEnum):
    """How far the conversation about one attempt has got."""

    NEW = 'new'
    PREPARING = 'preparing'
    READY = 'ready'
    STARTING = 'starting'
    RUNNING = 'running'
    SEALED = 'sealed'
    ACKNOWLEDGED = 'acknowledged'
    REAPED = 'reaped'
    CLOSED = 'closed'
    """One side refused the other; what became of the attempt is for a new connection to ask."""


ONCE_SEALED: Final = frozenset({Phase.SEALED, Phase.ACKNOWLEDGED, Phase.REAPED})
"""The phases in which the worker holds the digest of the manifest it sealed."""


class ProcessState(StrEnum):
    NOT_STARTED = 'not_started'
    RUNNING = 'running'
    EXITED = 'exited'


# --- What an attempt starts from ---------------------------------------------


class InputKind(StrEnum):
    """An input file. The value is its name in ``artifacts.py::ARTIFACT_ROOTS``, so no entry carries a path."""

    PLAN = 'plan.json'
    ITERATIONS = 'iterations.jsonl'


class InputEntry(ContractRecord):
    kind: InputKind
    size: int = Field(ge=0)
    sha256: Sha256Hex


class InputManifest(ContractRecord):
    """The files an attempt starts from; ``RemotePins.input_digest`` is its ``content_digest``.

    It travels as an object itself: its ``canonical_json``, whole, in the one
    controller ``Chunk`` whose ``object_sha256`` is that digest, before any
    object it names. An entry of size 0 needs no chunk.
    """

    entries: tuple[InputEntry, ...]

    @model_validator(mode='after')
    def _names_a_kind_once(self) -> Self:
        kinds = [entry.kind for entry in self.entries]
        if len(set(kinds)) != len(kinds):
            raise ValueError('entries names a kind twice')
        return self

    @classmethod
    def from_object(cls, data: bytes, sha256: str, policy: TransportPolicy) -> Self:
        """The manifest whose object is *data*; a ``ProtocolViolation`` unless it is exactly the one *sha256* names."""
        if (arrived := hashlib.sha256(data).hexdigest()) != sha256:
            raise ProtocolViolation(
                FaultCode.MISMATCHED_IDENTITY, f'the input manifest is {arrived}, expected {sha256}')
        manifest = _parsed(data, cls.model_validate_json, what='the input manifest')
        if manifest.canonical_json() != data:
            raise ProtocolViolation(FaultCode.MALFORMED, 'the input manifest is not in its canonical form')
        for entry in manifest.entries:
            _require_length(f'input {entry.kind}', entry.size, policy.max_file_bytes)
        _require_length('all inputs', sum(entry.size for entry in manifest.entries), policy.max_artifact_bytes)
        return manifest


# --- A sealed attempt --------------------------------------------------------


class OutputKind(StrEnum):
    TRANSCRIPT = 'transcript'
    VERDICT = 'verdict'
    MARKUP_OUTBOX = 'markup_outbox'
    PYTEST_RECORD = 'pytest_record'


def _contained(path: str) -> str:
    pure = PurePosixPath(path)
    if pure.is_absolute() or '..' in pure.parts or '\0' in path or str(pure) != path or path == '.':
        raise ValueError('not a normal relative path')
    return path


class OutputEntry(ContractRecord):
    """One file of a sealed attempt; ``path`` is relative to its attempt's output root."""

    kind: OutputKind
    path: Annotated[str, AfterValidator(_contained)]
    size: int = Field(ge=0)
    sha256: Sha256Hex
    mode: int = Field(ge=0, le=0o777)


class Omission(ContractRecord):
    """A kind of output the worker could not capture completely, and why."""

    kind: OutputKind
    reason: NonBlank


class ExitEvidence(StrEnum):
    """What shows that no process of the attempt is left."""

    CGROUP_EMPTY = 'cgroup_empty'
    DESCENDANTS_GONE = 'descendants_gone'
    """The supervisor adopts every orphan of the attempt, and has no descendant left."""
    PROCESS_GROUP_EMPTY = 'process_group_empty'
    NEVER_STARTED = 'never_started'


class ExitProof(ContractRecord):
    evidence: ExitEvidence
    observed_at: AwareDatetime
    boot_id: NonBlank


class _Answer(ContractRecord):
    """``AgentResult`` types this field as Any; here it is held to what JSON carries."""

    structured_output: JsonValue


_SURROGATE: Final = re.compile('[\ud800-\udfff]')


def _as_its_peer_reads_it(result: AgentResult) -> AgentResult:
    """A copy of *result* that survives the wire unchanged, so both machines compute one digest for it.

    A structured output JSON cannot carry is refused. A text cut inside a
    character is not, because a finished attempt must stay sealable: the cut is
    marked with U+FFFD. JSON cannot tell a ``CliSubtype`` from its spelling, so
    ``CliSubtype.parse`` restores the member.
    """
    return _with_cuts_marked(dataclasses.replace(
        result, subtype=CliSubtype.parse(result.subtype),
        structured_output=_Answer(structured_output=result.structured_output).structured_output,
    ))


def _with_cuts_marked(value: Any) -> Any:
    """*value* with U+FFFD for every surrogate in its texts: half a character, for which UTF-8 has no bytes."""
    match value:
        case str() if _SURROGATE.search(value):
            return _SURROGATE.sub('\N{REPLACEMENT CHARACTER}', value)
        case dict():
            return {_with_cuts_marked(key): _with_cuts_marked(item) for key, item in value.items()}
        case list() | tuple() | frozenset():
            return type(value)(_with_cuts_marked(item) for item in value)
        case _ if dataclasses.is_dataclass(value) and not isinstance(value, type):
            return dataclasses.replace(
                value, **{f.name: _with_cuts_marked(getattr(value, f.name)) for f in dataclasses.fields(value)})
        case _:
            return value


class Completed(ContractRecord):
    """The provider process returned a result, successful or not."""

    kind: Literal['completed'] = 'completed'
    result: Annotated[AgentResult, AfterValidator(_as_its_peer_reads_it)] = Field(repr=False)


class NotLaunched(ContractRecord):
    """The provider process never started, so running the attempt elsewhere duplicates nothing."""

    kind: Literal['not_launched'] = 'not_launched'
    reason: NonBlank


class Interrupted(ContractRecord):
    """The provider process was stopped before it returned a result, so what it spent is unknown."""

    kind: Literal['interrupted'] = 'interrupted'
    reason: NonBlank


AttemptOutcome: TypeAlias = Annotated[Completed | NotLaunched | Interrupted, Field(discriminator='kind')]


class SealedManifest(ContractRecord):
    """Everything a finished attempt leaves behind; its digest is what a receipt acknowledges."""

    request: RequestRef
    input_digest: Sha256Hex
    base_sha: CommitSha
    head_sha: CommitSha
    outcome: AttemptOutcome
    outputs: tuple[OutputEntry, ...]
    covered: tuple[OutputKind, ...]
    """The kinds captured completely, including one that turned out to have no files."""
    omissions: tuple[Omission, ...]
    exit_proof: ExitProof

    @model_validator(mode='after')
    def _is_consistent(self) -> Self:
        paths = [entry.path for entry in self.outputs]
        if len(set(paths)) != len(paths):
            raise ValueError('outputs names a path twice')
        covered, omitted = set(self.covered), {omission.kind for omission in self.omissions}
        if covered & omitted:
            raise ValueError(f'{sorted(covered & omitted)} both covered and omitted')
        if unaccounted := {entry.kind for entry in self.outputs} - covered - omitted:
            raise ValueError(f'{sorted(unaccounted)} neither covered nor omitted')
        never_started = self.exit_proof.evidence is ExitEvidence.NEVER_STARTED
        if never_started != isinstance(self.outcome, NotLaunched):
            raise ValueError(f'outcome {self.outcome.kind} contradicts evidence {self.exit_proof.evidence}')
        return self


# --- Frames ------------------------------------------------------------------


class FrameBase(ContractRecord):
    """What every frame says: the attempt it is about, and its place in its sender's stream."""

    request: RequestRef
    sequence: int = Field(ge=1)


class Prepare(FrameBase):
    kind: Literal['prepare'] = 'prepare'
    spec: AgentAttemptSpec

    @model_validator(mode='after')
    def _is_pinned(self) -> Self:
        pins_of(self.spec)
        return self


class Ready(FrameBase):
    """The workspace exists, and this is what the worker built it from."""

    kind: Literal['ready'] = 'ready'
    worker: WorkerIdentity
    spec_digest: Sha256Hex
    input_digest: Sha256Hex


_ON_THE_WIRE: Final = 'on-the-wire'


class Start(FrameBase):
    """Launch the prepared attempt with this credential, which only ``encode_frame`` writes out."""

    kind: Literal['start'] = 'start'
    spec_digest: Sha256Hex
    credential: SecretStr = Field(min_length=1)

    @field_serializer('credential', when_used='json')
    def _written_only_to_the_peer(self, credential: SecretStr, info: SerializationInfo) -> str:
        return credential.get_secret_value() if info.context == _ON_THE_WIRE else str(credential)


class Started(FrameBase):
    kind: Literal['started'] = 'started'
    started_at: AwareDatetime


class Progress(FrameBase):
    """What the agent has done, apart from whether the connection lives; None is an unavailable reading."""

    kind: Literal['progress'] = 'progress'
    process: ProcessState
    transcript_turns: int | None = Field(ge=0)
    transcript_at: AwareDatetime | None


class ToolMethod(StrEnum):
    LIST = 'tools/list'
    CALL = 'tools/call'


class ToolCall(FrameBase):
    kind: Literal['tool_call'] = 'tool_call'
    call_id: NonBlank
    server: NonBlank
    method: ToolMethod
    tool: NonBlank | None
    arguments: dict[str, JsonValue] = Field(repr=False)

    @model_validator(mode='after')
    def _names_a_tool_to_call(self) -> Self:
        if (self.tool is None) != (self.method is ToolMethod.LIST):
            raise ValueError(f'method {self.method} with tool={self.tool!r}')
        return self


class ToolReply(FrameBase):
    kind: Literal['tool_reply'] = 'tool_reply'
    call_id: NonBlank
    result: JsonValue = Field(repr=False)
    is_error: bool


class Heartbeat(FrameBase):
    """The connection lives. It says nothing about the agent."""

    kind: Literal['heartbeat'] = 'heartbeat'


class Cancel(FrameBase):
    kind: Literal['cancel'] = 'cancel'
    reason: NonBlank


class Inspect(FrameBase):
    kind: Literal['inspect'] = 'inspect'


class Status(FrameBase):
    """Where the attempt stands: the answer to an ``Inspect`` or to a ``Start`` the worker had already acted on,
    and what a connection hears before the seal of an attempt it did not prepare."""

    kind: Literal['status'] = 'status'
    worker: WorkerIdentity
    spec_digest: Sha256Hex | None
    """The spec the worker holds for this attempt; None exactly while ``phase`` is ``NEW``."""
    manifest_digest: Sha256Hex | None
    """The manifest the worker sealed, set exactly while ``phase`` is ``SEALED``, ``ACKNOWLEDGED`` or ``REAPED``.

    The worker keeps it after the reap, because a repeated reap must still be matched.
    """
    phase: Phase
    """How far the attempt has got. Never ``CLOSED``: that ends one connection, and the attempt outlives it."""
    process: ProcessState
    observed_at: AwareDatetime

    @model_validator(mode='after')
    def _names_what_its_phase_holds(self) -> Self:
        if self.phase is Phase.CLOSED:
            raise ValueError(f'phase {self.phase} is about a connection, not about the attempt')
        if (self.spec_digest is None) != (self.phase is Phase.NEW):
            raise ValueError(f'phase {self.phase} with spec_digest={self.spec_digest}')
        if (self.manifest_digest is not None) != (self.phase in ONCE_SEALED):
            raise ValueError(f'phase {self.phase} with manifest_digest={self.manifest_digest}')
        return self


class Seal(FrameBase):
    kind: Literal['seal'] = 'seal'
    manifest: SealedManifest


class Collect(FrameBase):
    """Send the sealed manifest and its files; it may be asked again."""

    kind: Literal['collect'] = 'collect'


class Chunk(FrameBase):
    """The next bytes of one file. They follow the control record and are never part of it."""

    kind: Literal['chunk'] = 'chunk'
    object_sha256: Sha256Hex
    offset: int = Field(ge=0)


class Acknowledge(FrameBase):
    """The receipt: the manifest and every file it names are durably stored on the workstation."""

    kind: Literal['acknowledge'] = 'acknowledge'
    manifest_digest: Sha256Hex
    stored_at: AwareDatetime


class Reap(FrameBase):
    """Delete the acknowledged copy."""

    kind: Literal['reap'] = 'reap'
    manifest_digest: Sha256Hex


class Fault(FrameBase):
    """The sender refused a frame and ends the conversation."""

    kind: Literal['fault'] = 'fault'
    code: FaultCode
    detail: str = Field(max_length=_MAX_DETAIL)


Frame: TypeAlias = Annotated[
    Prepare | Ready | Start | Started | Progress | ToolCall | ToolReply | Heartbeat | Cancel | Inspect
    | Status | Seal | Collect | Chunk | Acknowledge | Reap | Fault,
    Field(discriminator='kind'),
]
_FRAMES: Final[TypeAdapter[Frame]] = TypeAdapter(Frame)


# --- The codec ---------------------------------------------------------------

_MAGIC: Final = b'DFAW'
_PREAMBLE: Final = struct.Struct('>4sH')
"""Magic and version. Every version starts with these, so any peer's version can be read."""
_REST: Final = struct.Struct('>32sII')
_PREFIX_SIZE: Final = _PREAMBLE.size + _REST.size
_MAX_LENGTH: Final = 2**32 - 1


@functools.cache
def protocol_identity() -> ProtocolIdentity:
    """This code's protocol. The fingerprint is a digest of ``protocol_schema``."""
    shape = json.dumps(protocol_schema(), sort_keys=True, separators=(',', ':'))
    return ProtocolIdentity(version=PROTOCOL_VERSION, fingerprint=hashlib.sha256(shape.encode()).hexdigest())


def protocol_schema() -> dict[str, Any]:
    """The JSON schema of everything peers parse, without its prose: the frames, and the manifest a chunk carries."""
    return _without_prose({'frames': _FRAMES.json_schema(), 'input_manifest': InputManifest.model_json_schema()})


def _without_prose(schema: Any) -> Any:
    # A schema keyword's prose is a str; a field that happens to be called 'title' maps to a dict.
    if isinstance(schema, dict):
        return {
            key: _without_prose(value) for key, value in schema.items()
            if not (key in ('title', 'description') and isinstance(value, str))
        }
    return [_without_prose(item) for item in schema] if isinstance(schema, list) else schema


def _require_same_protocol(version: int, fingerprint: str | None) -> None:
    """Refuse any protocol but this code's; *fingerprint* is None while it is not read yet."""
    own = protocol_identity()
    if version != own.version:
        raise ProtocolViolation(
            FaultCode.UNSUPPORTED_VERSION, f'version {version}, but this side speaks version {own.version}')
    if fingerprint is not None and fingerprint != own.fingerprint:
        raise ProtocolViolation(
            FaultCode.SCHEMA_DRIFT, f'schema {fingerprint[:12]}, but this side has schema {own.fingerprint[:12]}')


def _require_length(name: str, size: int, limit: int) -> None:
    if size > limit:
        raise ProtocolViolation(FaultCode.OVERSIZE, f'{name} of {size} bytes, over the limit of {limit}')


def _require_sendable(frame: Frame, payload: bytes, policy: TransportPolicy) -> None:
    """The checks a frame passes on both sides, before it is sent and after it is read."""
    if isinstance(frame, Chunk) != bool(payload):
        raise ProtocolViolation(FaultCode.MALFORMED, f'a {frame.kind} frame with {len(payload)} payload bytes')
    if isinstance(frame, Prepare):
        pinned = pins_of(frame.spec).protocol
        _require_same_protocol(pinned.version, pinned.fingerprint)
    if isinstance(frame, Seal):
        for entry in frame.manifest.outputs:
            _require_length(f'output {entry.kind}', entry.size, policy.max_file_bytes)
        _require_length(
            'all outputs', sum(entry.size for entry in frame.manifest.outputs), policy.max_artifact_bytes)


def encode_frame(frame: Frame, policy: TransportPolicy, payload: bytes = b'') -> bytes:
    """*frame* as its peer reads it; *payload* is a ``Chunk``'s bytes. The result can hold a credential."""
    _require_length('payload', len(payload), policy.max_chunk_bytes)
    _require_sendable(frame, payload, policy)
    try:
        control = frame.model_dump_json(context=_ON_THE_WIRE).encode()
    except PydanticSerializationError:
        raise ProtocolViolation(
            FaultCode.INVALID_FIELD, f'a {frame.kind} frame holds text that UTF-8 cannot carry') from None
    _require_length('control record', len(control), policy.max_control_bytes)
    own = protocol_identity()
    return b''.join((
        _PREAMBLE.pack(_MAGIC, own.version),
        _REST.pack(bytes.fromhex(own.fingerprint), len(control), len(payload)),
        control, payload,
    ))


class Received(NamedTuple):
    """One frame off the wire, with a ``Chunk``'s bytes."""

    frame: Frame
    payload: bytes


class FrameDecoder:
    """Rebuilds one peer's frames from its byte stream.

    A stream is only readable from its start, so after the first violation
    every later call raises that violation again.
    """

    def __init__(self, policy: TransportPolicy) -> None:
        self._policy = policy
        self._buffer = bytearray()
        self._violation: ProtocolViolation | None = None

    def feed(self, data: bytes) -> Iterator[Received]:
        """Take *data* and yield every frame it completes; a violation is raised after the frames before it."""
        self._buffer += data
        return self._complete_frames()

    def finish(self) -> None:
        """The stream ended: refuse it if it ended inside a frame."""
        if self._violation is None and self._buffer:
            self._violation = ProtocolViolation(
                FaultCode.TRUNCATED, f'the stream ended {len(self._buffer)} bytes into a frame')
        if self._violation is not None:
            raise self._violation

    def _complete_frames(self) -> Iterator[Received]:
        while True:
            if self._violation is not None:
                self._buffer.clear()
                raise self._violation
            try:
                received = self._next()
            except ProtocolViolation as violation:
                self._violation = violation
                continue
            if received is None:
                return
            yield received

    def _next(self) -> Received | None:
        """The first buffered frame, or None until all of it has arrived."""
        buffer = self._buffer
        if len(buffer) < _PREAMBLE.size:
            return None
        magic, version = _PREAMBLE.unpack_from(buffer)
        if magic != _MAGIC:
            raise ProtocolViolation(FaultCode.MALFORMED, 'the stream does not start with a frame')
        _require_same_protocol(version, None)
        if len(buffer) < _PREFIX_SIZE:
            return None
        fingerprint, control_size, payload_size = _REST.unpack_from(buffer, _PREAMBLE.size)
        _require_same_protocol(version, fingerprint.hex())
        _require_length('control record', control_size, self._policy.max_control_bytes)
        _require_length('payload', payload_size, self._policy.max_chunk_bytes)
        control_end = _PREFIX_SIZE + control_size
        end = control_end + payload_size
        if len(buffer) < end:
            return None
        control, payload = bytes(buffer[_PREFIX_SIZE:control_end]), bytes(buffer[control_end:end])
        del buffer[:end]
        frame = _parsed(control, _FRAMES.validate_json, what='the control record')
        _require_sendable(frame, payload, self._policy)
        return Received(frame, payload)


_T = TypeVar('_T')


def _parsed(data: bytes, validate: Callable[[bytes], _T], *, what: str) -> _T:
    """*data* as the record *validate* reads, refused if it is not strict JSON; *what* names it in the refusal."""
    # The violation is raised outside the except blocks: a JSONDecodeError holds
    # the whole document, and an exception raised inside one would keep it.
    try:
        json.loads(data, object_pairs_hook=_unique_keys, parse_constant=_refuse_constant)
        return validate(data)
    except ProtocolViolation as refused:
        violation = ProtocolViolation(refused.code, refused.detail)
    except ValidationError as invalid:
        violation = _field_violation(invalid)
    except (ValueError, RecursionError) as unreadable:
        violation = ProtocolViolation(FaultCode.MALFORMED, f'{what} is not JSON ({type(unreadable).__name__})')
    raise violation


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ProtocolViolation(FaultCode.DUPLICATE_KEY, 'a JSON object repeats a key')
    return dict(pairs)


def _refuse_constant(name: str) -> None:
    raise ProtocolViolation(FaultCode.MALFORMED, f'{name} is not JSON')


def _field_violation(invalid: ValidationError) -> ProtocolViolation:
    """Name each field at fault and what is wrong with it, without its value."""
    errors = invalid.errors(include_url=False, include_context=False, include_input=False)
    missing = errors[0]['type'].startswith('missing')
    named = '; '.join(
        f'{".".join(str(part) for part in error["loc"]) or "kind"}: {error["type"]}' for error in errors)
    return ProtocolViolation(FaultCode.MISSING_FIELD if missing else FaultCode.INVALID_FIELD, named)


# --- The order of a conversation ---------------------------------------------


def _stay(*phases: Phase) -> dict[Phase, Phase]:
    return {phase: phase for phase in phases}


_OPEN: Final = tuple(phase for phase in Phase if phase is not Phase.CLOSED)
_LAUNCHING: Final = (Phase.PREPARING, Phase.READY, Phase.STARTING, Phase.RUNNING)

#: Who may send which frame in which phase, and the phase it leads to. Both
#: directions flow at once, so a frame stays legal in every phase its sender may
#: not yet know has come, such as an input chunk that crosses the seal of an
#: attempt that could not be prepared. A frame that late changes nothing, and its
#: receiver drops what it brings. Only a ``Prepare`` has no such grace: after an
#: ``Inspect`` it waits for the answer that the worker does not have the attempt.
_MOVES: Final[Mapping[tuple[type[FrameBase], Side], Mapping[Phase, Phase]]] = MappingProxyType({
    (Prepare, Side.CONTROLLER): {Phase.NEW: Phase.PREPARING},
    (Chunk, Side.CONTROLLER): _stay(Phase.PREPARING, Phase.READY, Phase.SEALED),
    (Ready, Side.WORKER): {Phase.PREPARING: Phase.READY},
    (Start, Side.CONTROLLER): {Phase.READY: Phase.STARTING, **_stay(Phase.STARTING, Phase.RUNNING, Phase.SEALED)},
    (Started, Side.WORKER): {Phase.STARTING: Phase.RUNNING},
    (Progress, Side.WORKER): _stay(Phase.RUNNING),
    (ToolCall, Side.WORKER): _stay(Phase.RUNNING),
    (ToolReply, Side.CONTROLLER): _stay(Phase.RUNNING, Phase.SEALED),
    (Cancel, Side.CONTROLLER): _stay(*_OPEN),
    (Inspect, Side.CONTROLLER): _stay(*_OPEN),
    (Status, Side.WORKER): _stay(*_OPEN),
    (Seal, Side.WORKER): {**dict.fromkeys(_LAUNCHING, Phase.SEALED), **_stay(*ONCE_SEALED)},
    (Collect, Side.CONTROLLER): _stay(Phase.SEALED, Phase.ACKNOWLEDGED),
    (Chunk, Side.WORKER): _stay(*ONCE_SEALED),
    (Acknowledge, Side.CONTROLLER): {Phase.SEALED: Phase.ACKNOWLEDGED, **_stay(Phase.ACKNOWLEDGED)},
    (Reap, Side.CONTROLLER): {Phase.ACKNOWLEDGED: Phase.REAPED, **_stay(Phase.REAPED)},
    **{(Heartbeat, side): _stay(*_OPEN) for side in Side},
    **{(Fault, side): dict.fromkeys(_OPEN, Phase.CLOSED) for side in Side},
})


def _facts_of(spec: AgentAttemptSpec) -> dict[str, Any]:
    """What *spec* settles about its attempt, by the ``Exchange`` field that holds it."""
    pins = pins_of(spec)
    return {
        'request': RequestRef.of(spec), 'spec_digest': spec.content_digest(), 'factory_sha': pins.factory_sha,
        'base_sha': pins.base_sha, 'input_digest': pins.input_digest,
    }


def _facts_in(frame: Frame) -> dict[str, Any]:
    """What the body of *frame* says about its attempt, by the ``Exchange`` field that holds it."""
    match frame:
        case Prepare(spec=spec):
            return _facts_of(spec)
        case Ready(worker=worker):
            return {
                'spec_digest': frame.spec_digest, 'factory_sha': worker.factory_sha,
                'input_digest': frame.input_digest,
            }
        case Status(worker=worker):
            kept = {'spec_digest': frame.spec_digest, 'manifest_digest': frame.manifest_digest}
            return {
                'factory_sha': worker.factory_sha,
                **{name: digest for name, digest in kept.items() if digest is not None},
            }
        case Seal(manifest=manifest):
            return {
                'request': manifest.request, 'base_sha': manifest.base_sha, 'input_digest': manifest.input_digest,
                'manifest_digest': manifest.content_digest(),
            }
        case Start():
            return {'spec_digest': frame.spec_digest}
        case Acknowledge() | Reap():
            return {'manifest_digest': frame.manifest_digest}
        case _:
            return {}


_ACTS_ON_WHAT_IS_HELD: Final = (Start, Acknowledge, Reap)
"""The frames that cite a digest an earlier frame established, and never establish one."""


@dataclass(frozen=True)
class Exchange:
    """One connection's conversation about one attempt, the same at both ends.

    Each peer passes it every frame it sends or receives. A new connection
    starts a new exchange; its first ``Status`` supplies the phase and the
    digests the worker has kept, so a sealed attempt can be collected or
    acknowledged again without another ``Prepare``.

    What identifies the attempt is None until a frame names it. From then on
    every frame that names it must name the same.
    """

    phase: Phase = Phase.NEW
    request: RequestRef | None = None
    spec_digest: str | None = None
    factory_sha: str | None = None
    base_sha: str | None = None
    input_digest: str | None = None
    manifest_digest: str | None = None
    frames: Mapping[Side, int] = field(default_factory=lambda: MappingProxyType(dict.fromkeys(Side, 0)))

    @classmethod
    def of(cls, spec: AgentAttemptSpec) -> Self:
        """The exchange of a peer that already knows which attempt it is about."""
        return cls(**_facts_of(spec))

    def after(self, frame: Frame, *, sender: Side) -> Exchange:
        """The exchange once *sender* has sent *frame*, or a ``ProtocolViolation`` that leaves this one as it is.

        A ``Start`` after the first, or a repeated receipt or reap, is legal
        and keeps the phase: the receiver answers it without acting again.
        """
        known = self._holding({'request': frame.request}, may_establish=True)
        expected = self.frames[sender] + 1
        if frame.sequence != expected:
            raise ProtocolViolation(
                FaultCode.BAD_ORDER, f'frame {frame.sequence} from the {sender}, expected frame {expected}')
        moves = _MOVES.get((type(frame), sender))
        if moves is None:
            raise ProtocolViolation(FaultCode.BAD_ORDER, f'the {sender} may not send a {frame.kind} frame')
        if self.phase not in moves:
            raise ProtocolViolation(FaultCode.BAD_ORDER, f'a {frame.kind} frame while {self.phase}')
        known = known._holding(_facts_in(frame), may_establish=not isinstance(frame, _ACTS_ON_WHAT_IS_HELD))
        phase = frame.phase if isinstance(frame, Status) and self.phase is Phase.NEW else moves[self.phase]
        return dataclasses.replace(
            known, phase=phase, frames=MappingProxyType({**self.frames, sender: frame.sequence}),
        )

    def _holding(self, facts: Mapping[str, Any], *, may_establish: bool) -> Exchange:
        """This exchange with *facts* in it; each must be the one it holds, or one it may still learn."""
        for name, named in facts.items():
            held = getattr(self, name)
            if held is None and may_establish:
                continue
            if named != held:
                expected = 'but none is held' if held is None else f'expected {held}'
                raise ProtocolViolation(FaultCode.MISMATCHED_IDENTITY, f'{name} is {named}, {expected}')
        return dataclasses.replace(self, **facts)
