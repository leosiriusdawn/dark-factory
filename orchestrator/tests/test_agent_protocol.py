"""The wire protocol between the workstation and an agent worker (plans/remote-agent-workers-prd.md §3)."""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import itertools
import json
import logging
import struct
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.cli_result import (
    AgentResult,
    CliSubtype,
    classify_cap_kill,
    is_resume_rejected,
    is_timed_out_with_progress,
    is_zero_output_timeout,
)
from shared.invocation_outcome import classify_invocation
from shared.mcp_connect_status import FailedMcpServer
from shared.process_cost import ProcessCostBasis
from shared.testing_resume_rejection import measured_resume_rejection

from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptIdentity,
    LaunchInputs,
    ProtocolIdentity,
    RemotePins,
)
from orchestrator.agent_protocol import (
    PROTOCOL_VERSION,
    Acknowledge,
    Cancel,
    Chunk,
    Collect,
    Completed,
    Exchange,
    ExitEvidence,
    ExitProof,
    Fault,
    FaultCode,
    Frame,
    FrameBase,
    FrameDecoder,
    Heartbeat,
    InputEntry,
    InputKind,
    InputManifest,
    Inspect,
    Interrupted,
    NotLaunched,
    Omission,
    OutputEntry,
    OutputKind,
    Phase,
    Prepare,
    ProcessState,
    Progress,
    ProtocolViolation,
    Ready,
    Reap,
    RequestRef,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    Status,
    ToolCall,
    ToolMethod,
    ToolReply,
    TransportPolicy,
    WorkerIdentity,
    encode_frame,
    protocol_identity,
    protocol_schema,
)
from orchestrator.agents.codex_login import CodexAuth

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'
_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
_REQUEST = RequestRef(request_id=uuid.UUID('6a4d3d0e-0f0e-4b39-8f0a-2f3f8d2f0a11'), generation=3)
_FACTORY, _BASE, _TIP, _INPUTS = 'a' * 40, 'b' * 40, 'c' * 40, 'd' * 64
_POLICY = TransportPolicy()


def _pins(**overrides: Any) -> RemotePins:
    return RemotePins(**{
        'protocol': protocol_identity(), 'profile': 'reviewer', 'generation': _REQUEST.generation,
        'factory_sha': _FACTORY, 'base_sha': _BASE, 'tip_sha': _TIP, 'input_digest': _INPUTS, **overrides,
    })


def _spec(*, pins: RemotePins | None = None, **launch: Any) -> AgentAttemptSpec:
    return AgentAttemptSpec(
        identity=AttemptIdentity(
            request_id=_REQUEST.request_id, project_id='dark_factory', task_id='15636',
            claimant='run-1/15636-abcd1234/pid=7', role='reviewer_comprehensive',
        ),
        launch=LaunchInputs(**{
            'prompt': 'Review ünïcode\nand "quotes".', 'system_prompt': 'You review.',
            'output_schema': {'type': 'object', 'properties': {'n': {'enum': [1, 2.5, None, True]}}},
            'claude_md_in_system_prompt': False, 'backend': Backend.CLAUDE, 'model': 'opus', 'effort': 'high',
            'codex_auth': CodexAuth.ANY, 'max_turns': 30, 'max_budget_usd': 2.0, 'timeout_seconds': 600.0,
            'startup_grace_secs': 120.0, 'server_error_startup_grace_secs': None, 'working_idle_secs': 900.0,
            'absolute_cap_secs': 3600.0, 'session_id': None, 'resume_session_id': 'the-session',
            'resume_prior_total_cost_usd': 2.25, 'allowed_tools': ('Read', 'mcp__verdict-tools__*'),
            'disallowed_tools': None, 'strict_mcp_config': True,
            'required_mcp_servers': frozenset({'verdict-tools'}), 'spawn_env': {'CLAUDE_SPAWN_ROLE': 'r'},
            **launch,
        }),
        sandboxed=True, billing=BillingMode.POOL, pins=pins or _pins(),
    )


_WORKER = WorkerIdentity(machine_id='m-1', principal='df-agent', boot_id='boot-1', factory_sha=_FACTORY)
_RESULT = AgentResult(
    success=False, output='half a review', cost_usd=0.75, duration_ms=1234, turns=3, session_id='the-session',
    structured_output={'verdict': 'PASS', 'n': [1, 2.5, None]}, subtype=CliSubtype.ERROR_MAX_TURNS,
    input_tokens=10, output_tokens=5, cache_read_tokens=2, cache_create_tokens=1, api_error_status=529,
    provider_retry_at=_NOW, transcript_turns=4, agentic_turns=30, model_id='claude-opus-5',
    cost_basis=ProcessCostBasis.SESSION_DELTA, reported_total_cost_usd=3.0,
    failed_mcp_servers=(FailedMcpServer('verdict-tools', 'ETIMEDOUT'),),
    unregistered_mcp_servers=frozenset({'verdict-tools', 'plan-tools'}), permission_denied_tools=('Bash',),
    cgroup_resources=AttemptResources(cgroup_capture=CgroupCapture.EXIT, cgroup_capture_reason='read', cpu_usec=9),
)


def _entry(path: str = 'verdicts/reviewer_comprehensive.json', **overrides: Any) -> OutputEntry:
    return OutputEntry(**{
        'kind': OutputKind.VERDICT, 'path': path, 'size': 12, 'sha256': 'e' * 64, 'mode': 0o644, **overrides,
    })


def _manifest(**overrides: Any) -> SealedManifest:
    return SealedManifest(**{
        'request': _REQUEST, 'input_digest': _INPUTS, 'base_sha': _BASE, 'head_sha': _TIP,
        'outcome': Completed(result=_RESULT), 'outputs': (_entry(),),
        'covered': (OutputKind.VERDICT, OutputKind.MARKUP_OUTBOX),
        'omissions': (Omission(kind=OutputKind.TRANSCRIPT, reason='the transcript was unreadable'),),
        'exit_proof': ExitProof(evidence=ExitEvidence.CGROUP_EMPTY, observed_at=_NOW, boot_id='boot-1'),
        **overrides,
    })


def _frame(kind: type[FrameBase], sequence: int = 1, **fields: Any) -> Any:
    return kind(request=fields.pop('request', _REQUEST), sequence=sequence, **fields)


def _every_frame() -> list[tuple[type[FrameBase], dict[str, Any]]]:
    spec, manifest = _spec(), _manifest()
    digest = manifest.content_digest()
    status = {'worker': _WORKER, 'spec_digest': spec.content_digest(), 'observed_at': _NOW}
    return [
        (Prepare, {'spec': spec}),
        (Ready, {'worker': _WORKER, 'spec_digest': spec.content_digest(), 'input_digest': _INPUTS}),
        (Start, {'spec_digest': spec.content_digest(), 'credential': _CREDENTIAL}),
        (Started, {'started_at': _NOW}),
        (Progress, {'process': ProcessState.RUNNING, 'transcript_turns': 2, 'transcript_at': _NOW}),
        (Progress, {'process': ProcessState.RUNNING, 'transcript_turns': None, 'transcript_at': None}),
        (ToolCall, {'call_id': 'c1', 'server': 'fused-memory', 'method': ToolMethod.CALL, 'tool': 'search',
                    'arguments': {'query': 'q', 'limit': 3}}),
        (ToolCall, {'call_id': 'c2', 'server': 'fused-memory', 'method': ToolMethod.LIST, 'tool': None,
                    'arguments': {}}),
        (ToolReply, {'call_id': 'c1', 'result': {'results': []}, 'is_error': False}),
        (Heartbeat, {}),
        (Cancel, {'reason': 'the operator revoked the grant'}),
        (Inspect, {}),
        (Status, {**status, 'phase': Phase.RUNNING, 'process': ProcessState.RUNNING, 'manifest_digest': None}),
        (Status, {**status, 'phase': Phase.SEALED, 'process': ProcessState.EXITED, 'manifest_digest': digest}),
        (Seal, {'manifest': manifest}),
        (Seal, {'manifest': _manifest(outcome=Interrupted(reason='cancelled'))}),
        (Collect, {}),
        (Acknowledge, {'manifest_digest': digest, 'stored_at': _NOW}),
        (Reap, {'manifest_digest': digest}),
        (Fault, {'code': FaultCode.BAD_ORDER, 'detail': 'start before ready'}),
    ]


def _decode(data: bytes, policy: TransportPolicy = _POLICY) -> list[Any]:
    return [received.frame for received in FrameDecoder(policy).feed(data)]


def _refusal(act: Callable[[], object]) -> ProtocolViolation:
    with pytest.raises(ProtocolViolation) as refused:
        act()
    return refused.value


# ``magic, version, fingerprint, control size, payload size``: the layout both
# peers must agree on, spelled here so a change to it is a visible one.
_PREFIX = struct.Struct('>4sH32sII')


def _wire(control: bytes, *, payload: bytes = b'', version: int = PROTOCOL_VERSION, fingerprint: str = '',
          control_size: int | None = None) -> bytes:
    return _PREFIX.pack(
        b'DFAW', version, bytes.fromhex(fingerprint or protocol_identity().fingerprint),
        len(control) if control_size is None else control_size, len(payload),
    ) + control + payload


def _rewritten(frame: Frame, change: Callable[[dict[str, Any]], object]) -> bytes:
    """*frame* on the wire after *change* edited its control record."""
    encoded = encode_frame(frame, _POLICY)
    record = json.loads(encoded[_PREFIX.size:])
    change(record)
    return _wire(json.dumps(record).encode())


class TestFramesSurviveTheWire:
    @pytest.mark.parametrize(
        ('kind', 'fields'), _every_frame(), ids=[kind.__name__ for kind, _ in _every_frame()])
    def test_a_frame_reads_back_as_it_was_written(self, kind: type[FrameBase], fields: dict[str, Any]) -> None:
        frame = _frame(kind, **fields)

        assert _decode(encode_frame(frame, _POLICY)) == [frame]

    def test_frames_are_found_however_the_stream_is_cut(self) -> None:
        frames = [_frame(kind, **fields) for kind, fields in _every_frame()]
        stream = b''.join(encode_frame(frame, _POLICY) for frame in frames)
        decoder, read = FrameDecoder(_POLICY), []

        for start in range(0, len(stream), 97):
            read += [received.frame for received in decoder.feed(stream[start:start + 97])]
        decoder.finish()

        assert read == frames

    def test_an_objects_bytes_travel_beside_their_record(self) -> None:
        data = bytes(range(256)) * 4
        frame = _frame(Chunk, object_sha256='e' * 64, offset=1024)

        [received] = FrameDecoder(_POLICY).feed(encode_frame(frame, _POLICY, data))

        assert (received.frame, received.payload) == (frame, data)


class TestAResultMeansTheSameOnBothMachines:
    """What the controller reads off a returned attempt: its classification, its bill and its resume facts."""

    @pytest.mark.parametrize('result', [
        _RESULT,
        AgentResult(success=True, output='done', cost_usd=0.5, subtype=CliSubtype.SUCCESS, session_id='s'),
        AgentResult(success=False, output='', timed_out=True, transcript_turns=0),
        AgentResult(success=False, output='', timed_out=True, transcript_turns=9, session_id='s'),
        AgentResult(success=False, output='', api_error='usage_limit_reached', provider_retry_at=_NOW),
        AgentResult(success=False, output='', subtype='a_subtype_nobody_has_measured'),
        measured_resume_rejection('the-session'),
    ], ids=['max-turns', 'success', 'wedge', 'timeout-with-progress', 'cap', 'unknown-subtype', 'resume-rejected'])
    def test_every_reading_is_kept(self, result: AgentResult) -> None:
        frame = _frame(Seal, manifest=_manifest(outcome=Completed(result=result)))

        [received] = _decode(encode_frame(frame, _POLICY))
        returned = received.manifest.outcome.result

        assert returned == result
        assert type(returned.subtype) is type(result.subtype)
        for reading in (is_resume_rejected, is_zero_output_timeout, is_timed_out_with_progress):
            assert reading(returned) == reading(result)
        assert classify_cap_kill(returned, budget_usd=2.0, max_turns=30, backend='claude') == classify_cap_kill(
            result, budget_usd=2.0, max_turns=30, backend='claude')
        assert classify_invocation(returned, strict_confirm=True) == classify_invocation(result, strict_confirm=True)

    def test_a_sealed_result_no_longer_follows_the_callers_object(self) -> None:
        verdict = {'issues': ['one']}
        result = AgentResult(success=True, output='done', structured_output=verdict)
        outcome = Completed(result=result)
        manifest = _manifest(outcome=outcome)
        sealed = manifest.content_digest()

        result.success = False
        verdict['issues'].append('another')

        assert outcome.result.success is True
        assert outcome.result.structured_output == {'issues': ['one']}
        assert manifest.content_digest() == sealed

    @pytest.mark.parametrize('answer', [
        {'score': float('nan')}, [float('inf')], {'files': {'a.py'}}, {1: 'a'},
    ], ids=['nan', 'infinity', 'a-set', 'a-numbered-key'])
    def test_an_answer_that_json_cannot_carry_is_refused_before_it_is_sealed(self, answer: Any) -> None:
        with pytest.raises(ValidationError, match='structured_output') as refused:
            Completed(result=AgentResult(success=True, output='done', structured_output=answer))

        assert 'nan' not in str(refused.value) and 'a.py' not in str(refused.value)

    def test_an_answer_that_overflows_a_float_is_refused_on_arrival(self) -> None:
        arriving = _rewritten(_frame(Seal, manifest=_manifest()), lambda r: r['manifest']['outcome']['result'].update(
            structured_output='OVERFLOW'))
        control = arriving[_PREFIX.size:].replace(b'"OVERFLOW"', b'1e999')

        refused = _refusal(lambda: _decode(_wire(control)))

        assert refused.code is FaultCode.INVALID_FIELD
        assert 'structured_output' in refused.detail

    def test_a_text_cut_inside_an_emoji_is_sealed_and_returned_with_the_cut_marked(self) -> None:
        cut = json.loads(r'"cut \ud83d"')
        manifest = _manifest(outcome=Completed(result=AgentResult(
            success=True, output=cut, stderr=f'{cut}!', subtype=cut, structured_output={cut: [cut, 1]},
            failed_mcp_servers=(FailedMcpServer('verdict-tools', cut),), permission_denied_tools=(cut,),
            unregistered_mcp_servers=frozenset({cut}),
        )))

        [received] = _decode(encode_frame(_frame(Seal, manifest=manifest), _POLICY))

        assert received.manifest == manifest
        assert received.manifest.content_digest() == manifest.content_digest()
        returned = received.manifest.outcome.result
        assert returned.output == 'cut \N{REPLACEMENT CHARACTER}'
        assert returned.structured_output == {returned.output: [returned.output, 1]}

    def test_what_is_not_a_result_is_refused_before_it_is_sealed(self) -> None:
        mistyped: dict[str, Any] = {'turns': '3'}

        with pytest.raises(ValidationError, match='turns'):
            Completed(result=AgentResult(success=True, output='done', **mistyped))

    def test_a_digest_does_not_depend_on_the_order_a_set_happens_to_have(self) -> None:
        one, other = _one_set_in_two_orders()
        assert one == other and list(one) != list(other)

        digests = {
            _manifest(outcome=Completed(
                result=AgentResult(success=True, output='done', unregistered_mcp_servers=servers),
            )).content_digest() for servers in (one, other)
        }

        assert len(digests) == 1


def _one_set_in_two_orders() -> tuple[frozenset[str], frozenset[str]]:
    """Equal sets that iterate differently, as two processes' sets do: members that collide keep insertion order."""
    for group in itertools.count():
        orders = {
            tuple(built): built
            for built in map(frozenset, itertools.permutations([f'server-{group}-{n}' for n in range(4)]))
        }
        if len(orders) > 1:
            one, other, *_ = orders.values()
            return one, other
    raise AssertionError('unreachable')


class TestAPeerThatDiffersIsRefusedBeforeItIsParsed:
    def test_another_version_is_named(self) -> None:
        refused = _refusal(lambda: _decode(_wire(b'not even json', version=PROTOCOL_VERSION + 1)))

        assert refused.code is FaultCode.UNSUPPORTED_VERSION
        assert str(PROTOCOL_VERSION + 1) in refused.detail

    def test_another_version_is_named_even_if_its_prefix_is_shorter(self) -> None:
        refused = _refusal(lambda: _decode(struct.pack('>4sH', b'DFAW', PROTOCOL_VERSION + 1)))

        assert refused.code is FaultCode.UNSUPPORTED_VERSION

    def test_another_schema_is_drift_not_a_bad_field(self) -> None:
        refused = _refusal(lambda: _decode(_wire(b'{"kind": "from_the_future"}', fingerprint='f' * 64)))

        assert refused.code is FaultCode.SCHEMA_DRIFT

    @pytest.mark.parametrize(('protocol', 'code'), [
        (ProtocolIdentity(version=PROTOCOL_VERSION + 1, fingerprint='f' * 64), FaultCode.UNSUPPORTED_VERSION),
        (ProtocolIdentity(version=PROTOCOL_VERSION, fingerprint='f' * 64), FaultCode.SCHEMA_DRIFT),
    ], ids=['version', 'fingerprint'])
    def test_a_spec_pinned_to_another_protocol_is_neither_sent_nor_accepted(
        self, protocol: ProtocolIdentity, code: FaultCode,
    ) -> None:
        stored = _frame(Prepare, spec=_spec(pins=_pins(protocol=protocol)))
        arriving = _rewritten(_frame(Prepare, spec=_spec()), lambda record: record['spec']['pins'].update(
            protocol=protocol.model_dump()))

        assert _refusal(lambda: encode_frame(stored, _POLICY)).code is code
        assert _refusal(lambda: _decode(arriving)).code is code

    def test_what_is_not_our_stream_is_malformed(self) -> None:
        assert _refusal(lambda: _decode(b'Welcome to host m-1!\n')).code is FaultCode.MALFORMED


class TestAFrameIsStrict:
    @pytest.mark.parametrize(('change', 'code', 'named'), [
        (lambda r: r.update(cwd='/home/me/lane'), FaultCode.INVALID_FIELD, 'cwd'),
        (lambda r: r['spec'].update(cwd='/home/me/lane'), FaultCode.INVALID_FIELD, 'cwd'),
        (lambda r: r['spec']['launch'].update(max_turns='30'), FaultCode.INVALID_FIELD, 'max_turns'),
        (lambda r: r['spec']['launch'].update(spawn_env={'PATH': '/bin'}), FaultCode.INVALID_FIELD, 'spawn_env'),
        (lambda r: r['spec']['pins'].update(tip_sha='HEAD'), FaultCode.INVALID_FIELD, 'tip_sha'),
        (lambda r: r['spec'].update(pins=None), FaultCode.INVALID_FIELD, 'prepare'),
        (lambda r: r['spec']['launch'].pop('prompt'), FaultCode.MISSING_FIELD, 'prompt'),
        (lambda r: r.pop('sequence'), FaultCode.MISSING_FIELD, 'sequence'),
        (lambda r: r.update(kind='launch_missiles'), FaultCode.INVALID_FIELD, 'kind'),
    ], ids=['extra', 'extra-nested', 'mistyped', 'env', 'sha', 'unpinned', 'missing', 'missing-sequence', 'kind'])
    def test_a_field_that_does_not_belong_is_named(
        self, change: Callable[[dict[str, Any]], object], code: FaultCode, named: str,
    ) -> None:
        refused = _refusal(lambda: _decode(_rewritten(_frame(Prepare, spec=_spec()), change)))

        assert refused.code is code
        assert named in refused.detail
        assert '/home/me' not in refused.detail

    def test_a_completed_attempt_without_its_result_is_incomplete(self) -> None:
        arriving = _rewritten(
            _frame(Seal, manifest=_manifest()), lambda r: r['manifest']['outcome'].pop('result'))

        refused = _refusal(lambda: _decode(arriving))

        assert refused.code is FaultCode.MISSING_FIELD
        assert 'result' in refused.detail

    @pytest.mark.parametrize(('control', 'code'), [
        (b'{"kind": "inspect", "sequence": 1, "sequence": 2}', FaultCode.DUPLICATE_KEY),
        (b'{"kind": "inspect", "request": {"generation": 1, "generation": 2}}', FaultCode.DUPLICATE_KEY),
        (b'{"kind": "progress", "transcript_turns": NaN}', FaultCode.MALFORMED),
        (b'{"kind": "inspect"', FaultCode.MALFORMED),
        (b'\xff\xfe', FaultCode.MALFORMED),
        (b'', FaultCode.MALFORMED),
        (b'[' * 100_000, FaultCode.MALFORMED),
        (b'[]', FaultCode.INVALID_FIELD),
    ], ids=['duplicate', 'nested-duplicate', 'nan', 'cut-json', 'not-utf8', 'empty', 'deep', 'not-an-object'])
    def test_a_control_record_that_is_not_one_json_object_is_refused(self, control: bytes, code: FaultCode) -> None:
        assert _refusal(lambda: _decode(_wire(control))).code is code

    @pytest.mark.parametrize(('kind', 'fields'), [
        (ToolReply, {'call_id': 'c1', 'result': {'text': 'found \ud83d'}, 'is_error': False}),
        (Prepare, {'spec': _spec(prompt='found \ud83d')}),
    ], ids=lambda part: part.__name__ if isinstance(part, type) else '')
    def test_a_frame_whose_text_has_no_bytes_is_refused_not_sent(
        self, kind: type[FrameBase], fields: dict[str, Any],
    ) -> None:
        refused = _refusal(lambda: encode_frame(_frame(kind, **fields), _POLICY))

        assert refused.code is FaultCode.INVALID_FIELD
        assert 'found' not in refused.detail


class TestLengthsAreBounded:
    _SMALL = TransportPolicy(max_control_bytes=2048, max_chunk_bytes=64, max_file_bytes=100, max_artifact_bytes=150)

    def test_an_oversize_record_is_refused_on_its_prefix_alone(self) -> None:
        prefix = _wire(b'', control_size=2049)

        assert _refusal(lambda: _decode(prefix, self._SMALL)).code is FaultCode.OVERSIZE

    def test_an_oversize_chunk_is_neither_sent_nor_accepted(self) -> None:
        chunk = _frame(Chunk, object_sha256='e' * 64, offset=0)
        sent = encode_frame(chunk, _POLICY, b'x' * 65)

        assert _refusal(lambda: encode_frame(chunk, self._SMALL, b'x' * 65)).code is FaultCode.OVERSIZE
        assert _refusal(lambda: _decode(sent, self._SMALL)).code is FaultCode.OVERSIZE

    def test_an_oversize_record_is_not_sent(self) -> None:
        fault = _frame(Prepare, spec=_spec(prompt='x' * 4096))

        assert _refusal(lambda: encode_frame(fault, self._SMALL)).code is FaultCode.OVERSIZE

    @pytest.mark.parametrize(('outputs', 'named'), [
        ((_entry(size=101),), 'output verdict of 101 bytes'),
        ((_entry('a', size=80), _entry('b', size=80)), 'all outputs of 160 bytes'),
    ], ids=['one-file', 'all-together'])
    def test_a_manifest_that_promises_too_much_is_refused(self, outputs: tuple[OutputEntry, ...], named: str) -> None:
        small_files = TransportPolicy(max_chunk_bytes=64, max_file_bytes=100, max_artifact_bytes=150)
        seal = _frame(Seal, manifest=_manifest(outputs=outputs))

        for refused in (
            _refusal(lambda: encode_frame(seal, small_files)),
            _refusal(lambda: _decode(encode_frame(seal, _POLICY), small_files)),
        ):
            assert refused.code is FaultCode.OVERSIZE
            assert named in refused.detail

    def test_only_a_chunk_carries_bytes_and_never_none(self) -> None:
        record = encode_frame(_frame(Inspect), _POLICY)[_PREFIX.size:]

        assert _refusal(lambda: encode_frame(_frame(Inspect), _POLICY, b'x')).code is FaultCode.MALFORMED
        assert _refusal(lambda: _decode(_wire(record, payload=b'x'))).code is FaultCode.MALFORMED
        assert _refusal(
            lambda: encode_frame(_frame(Chunk, object_sha256='e' * 64, offset=0), _POLICY),
        ).code is FaultCode.MALFORMED

    @pytest.mark.parametrize('kept', [3, _PREFIX.size - 1, _PREFIX.size, -1])
    def test_a_stream_that_ends_inside_a_frame_is_truncated(self, kept: int) -> None:
        decoder = FrameDecoder(_POLICY)

        assert list(decoder.feed(encode_frame(_frame(Inspect), _POLICY)[:kept])) == []
        assert _refusal(decoder.finish).code is FaultCode.TRUNCATED

    def test_a_refused_stream_stays_refused(self) -> None:
        good = encode_frame(_frame(Inspect), _POLICY)
        decoder = FrameDecoder(_POLICY)
        read: list[Any] = []

        def feed(data: bytes) -> None:
            read.extend(received.frame for received in decoder.feed(data))

        first = _refusal(lambda: feed(good + _wire(b'{')))
        second = _refusal(lambda: feed(good))

        assert read == [_frame(Inspect)]
        assert first.code is second.code is FaultCode.MALFORMED

    @pytest.mark.parametrize('limits', [
        {'max_control_bytes': 0}, {'max_chunk_bytes': -1}, {'max_file_bytes': 2**20 - 1},
        {'max_artifact_bytes': 1}, {'max_control_bytes': 2**32},
        {'heartbeat_secs': 0.0}, {'heartbeat_secs': -1.0}, {'heartbeat_secs': float('nan')},
        {'lease_secs': 0.0}, {'lease_secs': float('inf')}, {'lease_secs': 19.0, 'heartbeat_secs': 10.0},
        {'probe_secs': 0.0}, {'probe_secs': float('inf')}, {'work_secs': -1.0}, {'work_secs': float('nan')},
        {'exit_grace_secs': 0.0}, {'exit_grace_secs': float('inf')}, {'max_tool_calls': 0},
    ], ids=lambda limits: '-'.join(f'{name}={value}' for name, value in limits.items()))
    def test_a_policy_that_bounds_nothing_or_contradicts_itself_is_refused(self, limits: dict[str, Any]) -> None:
        with pytest.raises(ValueError, match=next(iter(limits))):
            TransportPolicy(**limits)


    def test_a_peer_may_miss_two_heartbeats_before_its_lease_is_up(self) -> None:
        policy = TransportPolicy()

        assert (policy.heartbeat_secs, policy.lease_secs) == (10.0, 30.0)
        assert TransportPolicy(heartbeat_secs=0.5, lease_secs=1.0).lease_secs == 1.0


def _inputs(*entries: InputEntry) -> InputManifest:
    return InputManifest(entries=entries or (
        InputEntry(kind=InputKind.PLAN, size=12, sha256='1' * 64),
        InputEntry(kind=InputKind.ITERATIONS, size=0, sha256=hashlib.sha256(b'').hexdigest()),
    ))


def _read_inputs(data: bytes, policy: TransportPolicy = _POLICY) -> InputManifest:
    return InputManifest.from_object(data, hashlib.sha256(data).hexdigest(), policy)


class TestAnInputManifestIsOneExactObject:
    def test_it_reads_back_as_it_was_written_under_the_digest_a_spec_pins(self) -> None:
        manifest = _inputs()

        assert manifest.content_digest() == hashlib.sha256(manifest.canonical_json()).hexdigest()
        assert InputManifest.from_object(manifest.canonical_json(), manifest.content_digest(), _POLICY) == manifest
        assert _read_inputs(InputManifest(entries=()).canonical_json()) == InputManifest(entries=())

    def test_bytes_that_are_not_the_pinned_ones_are_refused(self) -> None:
        refused = _refusal(lambda: InputManifest.from_object(_inputs().canonical_json(), 'd' * 64, _POLICY))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY

    @pytest.mark.parametrize(('data', 'code'), [
        (b'{"entries":[{"kind":"plan.json","sha256":"%s","size":1},{"kind":"plan.json","sha256":"%s","size":2}]}'
         % (b'1' * 64, b'2' * 64), FaultCode.INVALID_FIELD),
        (b'{"entries":[{"kind":"/home/me/.netrc","sha256":"%s","size":1}]}' % (b'1' * 64), FaultCode.INVALID_FIELD),
        (b'{"entries":[],"path":"/home/me/.netrc"}', FaultCode.INVALID_FIELD),
        (b'{"entries":[],"entries":[]}', FaultCode.DUPLICATE_KEY),
        (b'{"entries":[{"size":1,"kind":"plan.json","sha256":"%s"}]}' % (b'1' * 64), FaultCode.MALFORMED),
        (b'{"entries": []}', FaultCode.MALFORMED),
        (b'/home/me/.netrc', FaultCode.MALFORMED),
    ], ids=['repeated-kind', 'unknown-kind', 'unknown-field', 'duplicate-key', 'reordered', 'spaced', 'not-json'])
    def test_bytes_that_are_not_the_one_spelling_of_a_manifest_are_refused(
        self, data: bytes, code: FaultCode,
    ) -> None:
        refused = _refusal(lambda: _read_inputs(data))

        assert refused.code is code
        assert '/home/me' not in str(refused) and '1111' not in str(refused)

    @pytest.mark.parametrize(('sizes', 'named'), [
        ((101, 0), 'input plan.json of 101 bytes'), ((80, 80), 'all inputs of 160 bytes'),
    ], ids=['one-file', 'all-together'])
    def test_a_manifest_that_promises_too_much_is_refused(self, sizes: tuple[int, int], named: str) -> None:
        small_files = TransportPolicy(max_chunk_bytes=64, max_file_bytes=100, max_artifact_bytes=150)
        promised = _inputs(*(
            InputEntry(kind=kind, size=size, sha256='1' * 64) for kind, size in zip(InputKind, sizes, strict=True)))

        refused = _refusal(lambda: _read_inputs(promised.canonical_json(), small_files))

        assert refused.code is FaultCode.OVERSIZE
        assert named in refused.detail

    def test_the_fingerprint_covers_its_shape_as_well_as_the_frames(self) -> None:
        schema = protocol_schema()
        written = json.dumps(schema, sort_keys=True, separators=(',', ':')).encode()

        assert protocol_identity().fingerprint == hashlib.sha256(written).hexdigest()
        assert 'Prepare' in schema['frames']['$defs']
        assert 'InputEntry' in schema['input_manifest']['$defs']
        assert set(schema['input_manifest']['properties']) == {'entries'}


class TestASecretIsOnlyOnTheWire:
    def test_a_start_shows_its_credential_to_nobody_but_its_peer(self, caplog: pytest.LogCaptureFixture) -> None:
        start = _frame(Start, spec_digest='e' * 64, credential=_CREDENTIAL)

        with caplog.at_level(logging.DEBUG):
            logging.getLogger(__name__).info('%s %r %s %s', start, start, start.model_dump(), start.model_dump_json())
        wire = encode_frame(start, _POLICY)

        assert _CREDENTIAL not in caplog.text
        assert _CREDENTIAL.encode() in wire
        [received] = _decode(wire)
        assert received.credential.get_secret_value() == _CREDENTIAL

    def test_a_refused_start_does_not_quote_what_it_refused(self) -> None:
        start = _frame(Start, spec_digest='e' * 64, credential=_CREDENTIAL)
        arriving = [
            _rewritten(start, lambda r: r.update(credential=[_CREDENTIAL])),
            _rewritten(start, lambda r: r.update(spec_digest=_CREDENTIAL)),
            _wire(b'{"credential": "' + _CREDENTIAL.encode() + b'"'),
        ]

        for data in arriving:
            refused = _refusal(lambda data=data: _decode(data))
            assert _CREDENTIAL not in f'{refused} {refused!r} {refused.detail}'
            assert refused.__cause__ is None and refused.__context__ is None

    def test_a_blank_credential_is_not_one(self) -> None:
        with pytest.raises(ValidationError):
            _frame(Start, spec_digest='e' * 64, credential='')


class TestASealedManifestAccountsForItsAttempt:
    @pytest.mark.parametrize('path', ['/etc/passwd', '../escape', 'a/../../b', './a', 'a//b', '', '.', 'a\x00b', 'a/'])
    def test_a_path_outside_the_artifact_root_is_refused(self, path: str) -> None:
        with pytest.raises(ValidationError):
            _entry(path)

    @pytest.mark.parametrize('broken', [
        {'outputs': (_entry('a'), _entry('a'))},
        {'outputs': (_entry(kind=OutputKind.PYTEST_RECORD),)},
        {'covered': (OutputKind.VERDICT, OutputKind.TRANSCRIPT)},
        {'outcome': NotLaunched(reason='no sandbox')},
        {'exit_proof': ExitProof(evidence=ExitEvidence.NEVER_STARTED, observed_at=_NOW, boot_id='b')},
    ], ids=['duplicate-path', 'unaccounted-kind', 'covered-and-omitted', 'launched-proof', 'unlaunched-proof'])
    def test_a_manifest_that_contradicts_itself_is_refused(self, broken: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            _manifest(**broken)

    @pytest.mark.parametrize('outcome', [Completed(result=_RESULT), Interrupted(reason='cancelled')],
                             ids=['completed', 'interrupted'])
    def test_an_attempt_that_ran_may_be_proven_over_by_its_missing_descendants(
        self, outcome: Completed | Interrupted,
    ) -> None:
        proof = ExitProof(evidence=ExitEvidence.DESCENDANTS_GONE, observed_at=_NOW, boot_id='boot-1')

        assert _manifest(outcome=outcome, exit_proof=proof).exit_proof == proof
        with pytest.raises(ValidationError, match='descendants_gone'):
            _manifest(outcome=NotLaunched(reason='no sandbox'), exit_proof=proof)

    def test_an_attempt_that_never_launched_seals_with_proof_of_it(self) -> None:
        manifest = _manifest(
            outcome=NotLaunched(reason='no sandbox'), outputs=(),
            exit_proof=ExitProof(evidence=ExitEvidence.NEVER_STARTED, observed_at=_NOW, boot_id='b'),
        )

        [received] = _decode(encode_frame(_frame(Seal, manifest=manifest), _POLICY))

        assert received.manifest == manifest
        assert received.manifest.content_digest() == manifest.content_digest()

    @pytest.mark.parametrize(('phase', 'named', 'digest'), [
        (Phase.NEW, 'spec_digest', 'e' * 64),
        (Phase.READY, 'spec_digest', None),
        (Phase.RUNNING, 'manifest_digest', 'e' * 64),
        (Phase.SEALED, 'manifest_digest', None),
        (Phase.ACKNOWLEDGED, 'manifest_digest', None),
        (Phase.REAPED, 'manifest_digest', None),
    ])
    def test_a_status_names_each_digest_exactly_when_the_worker_holds_one(
        self, phase: Phase, named: str, digest: str | None,
    ) -> None:
        _, kind, fields = _status(phase)

        with pytest.raises(ValidationError, match=f'{named}='):
            _frame(kind, **{**fields, named: digest})

    def test_a_status_is_about_the_attempt_not_about_a_connection_that_closed(self) -> None:
        _, kind, fields = _status(Phase.CLOSED)

        with pytest.raises(ValidationError, match='phase closed'):
            _frame(kind, **fields)

    def test_a_time_without_a_zone_is_refused(self) -> None:
        with pytest.raises(ValidationError):
            _frame(Started, started_at=datetime(2026, 12, 30))


_C, _W = Side.CONTROLLER, Side.WORKER


def _played(*steps: tuple[Side, type[FrameBase], dict[str, Any]], start: Exchange | None = None) -> Exchange:
    """The exchange after *steps*, each sender numbering its own frames from 1."""
    exchange, sent = start or Exchange(), {_C: 0, _W: 0}
    for sender, kind, fields in steps:
        sent[sender] += 1
        exchange = exchange.after(_frame(kind, sent[sender], **fields), sender=sender)
    return exchange


_DIGEST, _SEALED_DIGEST = _spec().content_digest(), _manifest().content_digest()
_PREPARE = (_C, Prepare, {'spec': _spec()})
_READY = (_W, Ready, {'worker': _WORKER, 'spec_digest': _DIGEST, 'input_digest': _INPUTS})
_START = (_C, Start, {'spec_digest': _DIGEST, 'credential': _CREDENTIAL})
_STARTED = (_W, Started, {'started_at': _NOW})
_SEAL = (_W, Seal, {'manifest': _manifest()})
_ACK = (_C, Acknowledge, {'manifest_digest': _SEALED_DIGEST, 'stored_at': _NOW})
_REAP = (_C, Reap, {'manifest_digest': _SEALED_DIGEST})
_NOT_LAUNCHED = _manifest(
    outcome=NotLaunched(reason='no space for the inputs'), outputs=(),
    exit_proof=ExitProof(evidence=ExitEvidence.NEVER_STARTED, observed_at=_NOW, boot_id='boot-1'),
)
_CHUNK = {'object_sha256': 'e' * 64, 'offset': 0}
_INPUT, _OUTPUT = (_C, Chunk, _CHUNK), (_W, Chunk, _CHUNK)
_CALL = (_W, ToolCall, {'call_id': 'c1', 'server': 's', 'method': ToolMethod.CALL, 'tool': 't', 'arguments': {}})
_REPLY = (_C, ToolReply, {'call_id': 'c1', 'result': None, 'is_error': False})
_PROGRESS = (_W, Progress, {'process': ProcessState.RUNNING, 'transcript_turns': 1, 'transcript_at': _NOW})
_BEAT_C, _BEAT_W = (_C, Heartbeat, {}), (_W, Heartbeat, {})
_CANCEL = (_C, Cancel, {'reason': 'revoked'})
_INSPECT, _COLLECT = (_C, Inspect, {}), (_C, Collect, {})


def _status(phase: Phase, **fields: Any) -> tuple[Side, type[FrameBase], dict[str, Any]]:
    has_sealed = phase in (Phase.SEALED, Phase.ACKNOWLEDGED, Phase.REAPED)
    return _W, Status, {
        'worker': _WORKER, 'spec_digest': None if phase is Phase.NEW else _DIGEST,
        'manifest_digest': _SEALED_DIGEST if has_sealed else None, 'phase': phase,
        'process': ProcessState.EXITED, 'observed_at': _NOW, **fields,
    }


_SENDABLE = (
    _PREPARE, _INPUT, _READY, _START, _STARTED, _PROGRESS, _CALL, _REPLY, _CANCEL, _SEAL, _COLLECT, _OUTPUT, _ACK, _REAP,
)


@dataclass(frozen=True)
class _Peer:
    """One end of a connection: its own exchange, and the frames it sent that have not arrived."""

    side: Side
    exchange: Exchange
    under_way: tuple[Frame, ...] = ()

    @property
    def standing(self) -> tuple[Side, Phase, tuple[str, ...]]:
        return self.side, self.exchange.phase, tuple(frame.kind for frame in self.under_way)

    def sendings(self) -> Iterator[_Peer]:
        """This peer after each frame its own exchange lets it send."""
        if len(self.under_way) == 2:
            return
        for sender, kind, fields in _SENDABLE:
            if sender is self.side:
                frame = _frame(kind, self.exchange.frames[sender] + 1, **fields)
                with contextlib.suppress(ProtocolViolation):
                    yield _Peer(sender, self.exchange.after(frame, sender=sender), (*self.under_way, frame))

    def delivering_to(self, other: _Peer) -> tuple[_Peer, _Peer]:
        arriving, *rest = self.under_way
        return (
            dataclasses.replace(self, under_way=tuple(rest)),
            dataclasses.replace(other, exchange=other.exchange.after(arriving, sender=self.side)),
        )


class TestAnExchangeKeepsItsOrder:
    def test_an_attempt_runs_from_prepare_to_reap(self) -> None:
        exchange = _played(
            _PREPARE, _BEAT_C, _INPUT, _READY, _START, _STARTED, _BEAT_W, _PROGRESS, _CALL, _REPLY, _CANCEL, _SEAL,
            _OUTPUT, _ACK, _REAP,
        )

        assert exchange.phase is Phase.REAPED

    def test_a_sealed_attempt_is_collected_over_a_new_connection_without_a_launch(self) -> None:
        exchange = _played(
            _INSPECT, _status(Phase.SEALED), _COLLECT, _SEAL, _COLLECT, _SEAL, _ACK, _ACK, _REAP, _REAP,
            start=Exchange.of(_spec()),
        )

        assert exchange.phase is Phase.REAPED

    @pytest.mark.parametrize('steps', [
        (_status(Phase.SEALED), _ACK, _REAP),
        (_status(Phase.ACKNOWLEDGED), _REAP),
        (_status(Phase.REAPED), _REAP),
    ], ids=['receipt', 'reap', 'repeated-reap'])
    def test_what_a_lost_connection_swallowed_is_sent_again_without_collecting(self, steps: tuple[Any, ...]) -> None:
        assert _played(_INSPECT, *steps, start=Exchange.of(_spec())).phase is Phase.REAPED

    def test_a_worker_that_never_heard_of_the_attempt_can_still_be_sent_it(self) -> None:
        assert _played(_INSPECT, _status(Phase.NEW), _PREPARE, _READY).phase is Phase.READY

    @pytest.mark.parametrize('seen', [(_START,), (_START, _STARTED), (_START, _STARTED, _SEAL)])
    def test_a_repeated_start_changes_nothing(self, seen: tuple[Any, ...]) -> None:
        before = _played(_PREPARE, _READY, *seen)

        assert _played(_PREPARE, _READY, *seen, _START).phase is before.phase

    def test_a_cancel_may_cross_the_seal_it_did_not_see(self) -> None:
        assert _played(_PREPARE, _READY, _START, _STARTED, _SEAL, _CANCEL).phase is Phase.SEALED

    def test_inputs_may_cross_the_seal_of_an_attempt_that_never_launched(self) -> None:
        digest = _NOT_LAUNCHED.content_digest()

        exchange = _played(
            _PREPARE, _INPUT, (_W, Seal, {'manifest': _NOT_LAUNCHED}), _INPUT,
            (_C, Acknowledge, {'manifest_digest': digest, 'stored_at': _NOW}), (_C, Reap, {'manifest_digest': digest}),
        )

        assert exchange.phase is Phase.REAPED

    @pytest.mark.parametrize('phase', [phase for phase in Phase if phase is not Phase.CLOSED])
    def test_a_cancel_may_cross_the_answer_that_says_how_far_the_attempt_got(self, phase: Phase) -> None:
        assert _played(_INSPECT, _status(phase), _CANCEL, start=Exchange.of(_spec())).phase is phase

    @pytest.mark.parametrize('known', [
        Exchange.of(_spec()),
        *(_played(_INSPECT, _status(phase)) for phase in (
            Phase.PREPARING, Phase.READY, Phase.STARTING, Phase.RUNNING, Phase.SEALED, Phase.ACKNOWLEDGED)),
    ], ids=lambda known: known.phase.value)
    def test_what_one_side_may_send_the_other_accepts_however_their_frames_cross(self, known: Exchange) -> None:
        """Every order in which two peers can send and receive, with up to two frames under way each way."""
        reached, unexplored = set(), [(_Peer(_C, known), _Peer(_W, known))]
        while unexplored:
            peers = unexplored.pop()
            if (standing := frozenset(peer.standing for peer in peers)) in reached:
                continue
            reached.add(standing)
            for sender, receiver in (peers, peers[::-1]):
                unexplored += [(sent, receiver) for sent in sender.sendings()]
                if sender.under_way:
                    unexplored.append(sender.delivering_to(receiver))

        assert frozenset((side, Phase.REAPED, ()) for side in Side) in reached

    @pytest.mark.parametrize('steps', [
        (_START,),
        (_PREPARE, _START),
        (_PREPARE, _PREPARE),
        (_PREPARE, _READY, _STARTED),
        (_PREPARE, _READY, _START, _ACK),
        (_PREPARE, _READY, _START, _STARTED, _COLLECT),
        (_PREPARE, _READY, _START, _STARTED, _SEAL, _REAP),
        (_PREPARE, _READY, _START, _STARTED, _SEAL, _ACK, _START),
        (_PREPARE, (_W, Fault, {'code': FaultCode.INVALID_FIELD, 'detail': 'd'}), _BEAT_C),
    ], ids=['start-first', 'start-before-ready', 'prepare-twice', 'started-before-start', 'receipt-before-seal',
            'collect-before-seal', 'reap-before-receipt', 'start-after-receipt', 'after-a-fault'])
    def test_a_frame_out_of_order_is_refused_and_changes_nothing(self, steps: tuple[Any, ...]) -> None:
        before = _played(*steps[:-1])
        sender, kind, fields = steps[-1]
        sequence = 1 + sum(1 for step in steps[:-1] if step[0] is sender)

        refused = _refusal(lambda: before.after(_frame(kind, sequence, **fields), sender=sender))

        assert refused.code is FaultCode.BAD_ORDER
        assert before == _played(*steps[:-1])

    @pytest.mark.parametrize('sent', [
        (_W, Start, _START[2]), (_W, Prepare, _PREPARE[2]), (_C, Ready, _READY[2]), (_C, Seal, _SEAL[2]),
        (_W, Acknowledge, _ACK[2]),
    ], ids=lambda step: f'{step[1].__name__}-from-{step[0]}')
    def test_a_frame_from_the_wrong_side_is_refused(self, sent: tuple[Side, type[FrameBase], dict[str, Any]]) -> None:
        sender, kind, fields = sent

        refused = _refusal(lambda: Exchange().after(_frame(kind, 1, **fields), sender=sender))

        assert refused.code is FaultCode.BAD_ORDER
        assert sender.value in refused.detail

    @pytest.mark.parametrize('sequence', [1, 3], ids=['replayed', 'skipped'])
    def test_each_side_numbers_its_frames_without_a_gap(self, sequence: int) -> None:
        exchange = _played(_PREPARE)

        refused = _refusal(lambda: exchange.after(_frame(Heartbeat, sequence), sender=_C))

        assert refused.code is FaultCode.BAD_ORDER


_OTHER_FACTORY = _WORKER.model_copy(update={'factory_sha': 'f' * 40})
_OTHER_SEAL = (_W, Seal, {'manifest': _manifest(head_sha=_BASE)})
_OTHER_ACK = (_C, Acknowledge, {**_ACK[2], 'manifest_digest': 'f' * 64})
_OTHER_REAP = (_C, Reap, {'manifest_digest': 'f' * 64})


class TestAnExchangeIsAboutOneAttempt:
    @pytest.mark.parametrize('answer', [
        _status(Phase.READY, spec_digest='f' * 64),
        _status(Phase.READY, worker=_WORKER.model_copy(update={'factory_sha': 'f' * 40})),
    ], ids=['another-spec', 'another-factory'])
    def test_a_worker_found_again_must_hold_this_attempt(
        self, answer: tuple[Side, type[FrameBase], dict[str, Any]],
    ) -> None:
        reconnected = _played(_INSPECT, start=Exchange.of(_spec()))
        sender, kind, fields = answer

        refused = _refusal(lambda: reconnected.after(_frame(kind, 1, **fields), sender=sender))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY

    @pytest.mark.defect('review:15636:37bf2e944e95')
    @pytest.mark.parametrize(('start', 'before', 'step'), [
        (Exchange.of(_spec()), (_status(Phase.SEALED),), _OTHER_ACK),
        (Exchange.of(_spec()), (_status(Phase.SEALED),), _OTHER_SEAL),
        (Exchange.of(_spec()), (_status(Phase.SEALED), _ACK), _OTHER_REAP),
        (Exchange.of(_spec()), (_status(Phase.SEALED), _ACK), _OTHER_SEAL),
        (Exchange.of(_spec()), (_status(Phase.ACKNOWLEDGED),), _OTHER_REAP),
        (Exchange.of(_spec()), (_status(Phase.REAPED),), _OTHER_REAP),
        (Exchange.of(_spec()), (_status(Phase.SEALED),), _status(Phase.SEALED, manifest_digest='f' * 64)),
        (Exchange(), (_status(Phase.READY),), (_C, Start, {**_START[2], 'spec_digest': 'f' * 64})),
        (Exchange(), (_status(Phase.PREPARING),), (_W, Ready, {**_READY[2], 'spec_digest': 'f' * 64})),
        (Exchange(), (_status(Phase.PREPARING),), (_W, Ready, {**_READY[2], 'worker': _OTHER_FACTORY})),
        (Exchange(), (_status(Phase.PREPARING), _READY), (_W, Seal, {'manifest': _manifest(input_digest='f' * 64)})),
    ], ids=['receipt', 'seal', 'reap', 'seal-after-receipt', 'reap-once-acknowledged', 'repeated-reap',
            'another-status', 'start-spec', 'ready-spec', 'ready-factory', 'seal-inputs'])
    def test_a_new_connection_holds_later_frames_to_what_it_was_told(
        self, start: Exchange, before: tuple[Any, ...], step: tuple[Side, type[FrameBase], dict[str, Any]],
    ) -> None:
        reconnected = _played(_INSPECT, *before, start=start)
        sender, kind, fields = step
        frame = _frame(kind, reconnected.frames[sender] + 1, **fields)

        refused = _refusal(lambda: reconnected.after(frame, sender=sender))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY

    @pytest.mark.parametrize(('phase', 'step'), [
        (Phase.READY, _START), (Phase.SEALED, _ACK), (Phase.ACKNOWLEDGED, _REAP),
    ], ids=['start', 'receipt', 'reap'])
    def test_a_frame_that_acts_on_a_digest_nobody_established_is_refused(
        self, phase: Phase, step: tuple[Side, type[FrameBase], dict[str, Any]],
    ) -> None:
        sender, kind, fields = step

        refused = _refusal(lambda: Exchange(phase=phase).after(_frame(kind, **fields), sender=sender))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY

    @pytest.mark.parametrize('request_ref', [
        RequestRef(request_id=uuid.UUID(int=7), generation=_REQUEST.generation),
        RequestRef(request_id=_REQUEST.request_id, generation=_REQUEST.generation - 1),
    ], ids=['another-request', 'an-older-generation'])
    def test_a_frame_about_another_attempt_is_refused(self, request_ref: RequestRef) -> None:
        exchange = _played(_PREPARE)

        refused = _refusal(lambda: exchange.after(_frame(Cancel, 2, request=request_ref, reason='r'), sender=_C))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY

    @pytest.mark.parametrize(('before', 'step'), [
        ((), (_C, Prepare, {'spec': _spec(pins=_pins(generation=4))})),
        ((_PREPARE,), (_W, Ready, {**_READY[2], 'spec_digest': 'f' * 64})),
        ((_PREPARE,), (_W, Ready, {**_READY[2], 'input_digest': 'f' * 64})),
        ((_PREPARE,), (_W, Ready, {**_READY[2], 'worker': _WORKER.model_copy(update={'factory_sha': 'f' * 40})})),
        ((_PREPARE, _READY), (_C, Start, {**_START[2], 'spec_digest': 'f' * 64})),
        ((_PREPARE, _READY, _START), (_C, Start, {**_START[2], 'spec_digest': 'f' * 64})),
        ((_PREPARE, _READY, _START, _STARTED), (_W, Seal, {'manifest': _manifest(input_digest='f' * 64)})),
        ((_PREPARE, _READY, _START, _STARTED), (_W, Seal, {'manifest': _manifest(base_sha='f' * 40)})),
        ((_PREPARE, _READY, _START, _STARTED), (_W, Seal, {'manifest': _manifest(
            request=RequestRef(request_id=uuid.UUID(int=7), generation=3))})),
        ((_PREPARE, _READY, _START, _STARTED, _SEAL, _COLLECT), (_W, Seal, {'manifest': _manifest(head_sha=_BASE)})),
        ((_PREPARE, _READY, _START, _STARTED, _SEAL), (_C, Acknowledge, {**_ACK[2], 'manifest_digest': 'f' * 64})),
        ((_PREPARE, _READY, _START, _STARTED, _SEAL, _ACK), (_C, Reap, {'manifest_digest': 'f' * 64})),
    ], ids=['prepare-generation', 'ready-spec', 'ready-inputs', 'ready-factory', 'start-spec', 'repeated-start-spec',
            'seal-inputs', 'seal-base', 'seal-request', 'another-seal', 'receipt', 'reap'])
    def test_a_frame_that_names_something_else_is_refused(
        self, before: tuple[Any, ...], step: tuple[Side, type[FrameBase], dict[str, Any]],
    ) -> None:
        sender, kind, fields = step
        sequence = 1 + sum(1 for earlier in before if earlier[0] is sender)

        refused = _refusal(lambda: _played(*before).after(_frame(kind, sequence, **fields), sender=sender))

        assert refused.code is FaultCode.MISMATCHED_IDENTITY
