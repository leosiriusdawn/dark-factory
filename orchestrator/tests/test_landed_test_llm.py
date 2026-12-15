"""The landed-test check's two blinded LLM readers (evals/landed_test_llm.py).

Each reader is driven through its public constructor with a recording
``invoke`` that answers with ``_eval_refusal.answered`` or
``refused_agent_result``; no real CLI runs.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from _eval_refusal import answered, refused_agent_result
from _landed_test_rig import (
    CANDIDATE,
    CANDIDATE_CELL,
    CANDIDATE_MODEL,
    PRODUCTION_TEST,
    TEST_MUL,
    TEST_PATH,
)
from shared.cli_invoke import AgentResult, SubprocessResult

from orchestrator.evals.configs import CODEX_SOL_MODEL
from orchestrator.evals.landed_test_llm import (
    AdapterAnswer,
    AdaptRequest,
    AuditedFile,
    AuditItem,
    AuditRequest,
    ClaudeTestAdapter,
    CodexTestAuditor,
    OfferedTest,
    TestFileView,
    apply_edits,
    chatgpt_login_runner,
)
from orchestrator.evals.landed_test_records import (
    AdapterVerdict,
    AuditVerdict,
    CannotRunCause,
    FileEdit,
    TestOutcome,
    TestRun,
)
from orchestrator.evals.measurement import MeasurementStage, Scored, Unmeasured, UnmeasuredCause

pytestmark = pytest.mark.medium

CANNOT_IMPORT = TestRun(
    TestOutcome.CANNOT_RUN, cause=CannotRunCause.COLLECTION_OR_SETUP,
    detail="collection failure\nImportError: cannot import name 'mul' from 'calc'",
)
OTHER_TEST = f'{TEST_PATH}::test_other'
TWO_TEST_SOURCE = PRODUCTION_TEST + '\n\ndef test_other():\n    assert mul(1, 1) == 1\n'


def _recording_invoke(*results: AgentResult) -> tuple[Callable[..., Awaitable[AgentResult]], list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    queue = list(results)

    async def invoke(**kwargs: Any) -> AgentResult:
        calls.append(kwargs)
        return queue.pop(0)

    return invoke, calls


def _request(tree: Path, *, source: str = PRODUCTION_TEST, offered: tuple[str, ...] = (TEST_MUL,)) -> AdaptRequest:
    return AdaptRequest(
        tree=tree,
        round=1,
        files=(TestFileView(TEST_PATH, source),),
        offered=tuple(OfferedTest(node_id, CANNOT_IMPORT) for node_id in offered),
    )


def _edit(old: str = 'from calc import mul', new: str = 'from calc import multiply as mul', path: str = TEST_PATH):
    return {'path': path, 'old': old, 'new': new, 'why': 'mul is called multiply here'}


def _ruling(node_id: str = TEST_MUL, verdict: str = 'adapted', internal: str = '') -> dict[str, str]:
    return {'node_id': node_id, 'verdict': verdict, 'reason': 'renamed function', 'internal': internal}


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    path = tmp_path / '3f0c2a9e' / 'tree'
    path.mkdir(parents=True)
    return path


@pytest.mark.asyncio
class TestClaudeTestAdapter:
    async def test_dispatch_is_a_read_only_opus_agent_in_the_blinded_tree(self, tree: Path):
        invoke, calls = _recording_invoke(answered({'edits': [_edit()], 'rulings': [_ruling()]}))

        await ClaudeTestAdapter(invoke=invoke).adapt(_request(tree))

        (call,) = calls
        assert call['backend'] == 'claude'
        assert call['model'] == 'opus'
        assert call['cwd'] == tree
        assert call['allowed_tools'] == ['Read', 'Glob', 'Grep']
        assert {'Bash', 'Edit', 'Write', 'WebFetch', 'WebSearch'} <= set(call['disallowed_tools'])
        assert call['strict_mcp_config'] is True
        assert call['mcp_config'] == {'mcpServers': {}}
        assert call['setting_sources'] == []
        assert call['output_schema']['required'] == ['edits', 'rulings']

    async def test_the_prompt_carries_the_offered_tests_their_runs_and_production_sources(self, tree: Path):
        invoke, calls = _recording_invoke(answered({'edits': [_edit()], 'rulings': [_ruling()]}))

        await ClaudeTestAdapter(invoke=invoke).adapt(_request(tree))

        prompt, system_prompt = calls[0]['prompt'], calls[0]['system_prompt']
        assert TEST_MUL in prompt
        assert "ImportError: cannot import name 'mul' from 'calc'" in prompt
        assert PRODUCTION_TEST in prompt
        for verdict in AdapterVerdict:
            assert verdict.value in system_prompt

    async def test_nothing_the_adapter_sees_names_the_arm(self, tree: Path):
        invoke, calls = _recording_invoke(answered({'edits': [_edit()], 'rulings': [_ruling()]}))

        await ClaudeTestAdapter(invoke=invoke).adapt(_request(tree))

        seen = (calls[0]['prompt'], calls[0]['system_prompt'], str(calls[0]['cwd']))
        for secret in (CANDIDATE, CANDIDATE_MODEL, CANDIDATE_CELL):
            assert not any(secret in text for text in seen), secret

    async def test_a_well_formed_answer_parses_to_edits_and_rulings(self, tree: Path):
        payload = {
            'edits': [_edit(), _edit(old='mul(2, 3)', new='mul(2, 3)')],
            'rulings': [_ruling(), _ruling(OTHER_TEST, 'not_portable', internal='calc._cache')],
        }
        invoke, _calls = _recording_invoke(answered(payload, cost_usd=0.7))

        outcome = await ClaudeTestAdapter(invoke=invoke).adapt(
            _request(tree, source=TWO_TEST_SOURCE, offered=(TEST_MUL, OTHER_TEST)),
        )

        assert isinstance(outcome, Scored)
        answer: AdapterAnswer = outcome.value
        assert answer.edits[0] == FileEdit(TEST_PATH, 'from calc import mul', 'from calc import multiply as mul',
                                           'mul is called multiply here')
        assert answer.ruling_for(TEST_MUL).verdict is AdapterVerdict.ADAPTED
        assert answer.ruling_for(OTHER_TEST).internal == 'calc._cache'
        assert outcome.cost_usd == 0.7

    @pytest.mark.parametrize(
        ('payload', 'problem'),
        [
            ({'edits': [_edit(old='absent text')], 'rulings': [_ruling()]}, '0 times'),
            ({'edits': [_edit(old='mul')], 'rulings': [_ruling()]}, 'times'),
            ({'edits': [_edit(path='pkg/calc.py')], 'rulings': [_ruling()]}, 'not offered'),
            ({'edits': [_edit()], 'rulings': [_ruling(), _ruling(OTHER_TEST)]}, 'not offered'),
            ({'edits': [_edit()], 'rulings': []}, 'omits'),
            ({'edits': [], 'rulings': [_ruling(verdict='not_portable')]}, 'internal'),
            ({'edits': [], 'rulings': [_ruling(verdict='rewrote_it')]}, 'rewrote_it'),
        ],
    )
    async def test_an_answer_that_does_not_fit_the_request_is_unmeasured(self, tree: Path, payload, problem):
        invoke, _calls = _recording_invoke(answered(payload))

        outcome = await ClaudeTestAdapter(invoke=invoke).adapt(_request(tree))

        assert isinstance(outcome, Unmeasured)
        assert outcome.cause is UnmeasuredCause.UNPARSEABLE
        assert problem in outcome.reason
        assert outcome.stage is MeasurementStage.LANDED_TEST_ADAPTER

    async def test_a_transport_refusal_is_unmeasured_never_a_ruling(self, tree: Path):
        invoke, _calls = _recording_invoke(refused_agent_result())

        outcome = await ClaudeTestAdapter(invoke=invoke).adapt(_request(tree))

        assert isinstance(outcome, Unmeasured)
        assert outcome.cause is not UnmeasuredCause.UNPARSEABLE


def _audit_request() -> AuditRequest:
    return AuditRequest(items=(
        AuditItem(TEST_MUL, TEST_PATH, PRODUCTION_TEST, PRODUCTION_TEST.replace('== 6', '== 7')),
        AuditItem(OTHER_TEST, TEST_PATH, TWO_TEST_SOURCE, TWO_TEST_SOURCE.replace('import mul', 'import multiply as mul')),
    ))


def _marks(*entries: tuple[str, str]) -> dict[str, Any]:
    return {'marks': [{'node_id': node_id, 'verdict': verdict, 'reason': 'r'} for node_id, verdict in entries]}


class _RecordingRunner:
    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, cmd, cwd, env, **kwargs: Any) -> SubprocessResult:
        self.calls.append(((cmd, cwd, env), kwargs))
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)


@pytest.mark.asyncio
class TestCodexTestAuditor:
    async def test_dispatch_is_codex_sol_read_only_in_a_fresh_empty_directory(self):
        seen_cwd: list[tuple[Path, list[str]]] = []
        invoke, calls = _recording_invoke(answered(_marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'not_weakened'))))

        async def observing_invoke(**kwargs: Any) -> AgentResult:
            seen_cwd.append((kwargs['cwd'], sorted(p.name for p in Path(kwargs['cwd']).iterdir())))
            return await invoke(**kwargs)

        await CodexTestAuditor(invoke=observing_invoke).audit(_audit_request())

        (call,) = calls
        assert call['backend'] == 'codex'
        assert call['model'] == CODEX_SOL_MODEL
        assert call['allowed_tools'] == ['Read', 'Glob', 'Grep']
        ((cwd, entries),) = seen_cwd
        assert set(entries) <= {'.git'}
        assert not Path(cwd).exists()

    async def test_the_runner_strips_codex_credentials(self):
        inner = _RecordingRunner()
        invoke, calls = _recording_invoke(answered(_marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'not_weakened'))))

        await CodexTestAuditor(invoke=invoke, cli_runner=inner).audit(_audit_request())
        await calls[0]['runner'](['codex'], Path('/x'), {'OPENAI_API_KEY': 'k', 'KEEP': '1'}, backend='codex', model='m')

        ((_cmd, _cwd, env), _kwargs) = inner.calls[0]
        assert env == {'KEEP': '1'}

    async def test_the_prompt_holds_originals_and_adaptations_and_no_arm_identity(self):
        invoke, calls = _recording_invoke(answered(_marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'not_weakened'))))

        await CodexTestAuditor(invoke=invoke).audit(_audit_request())

        text = calls[0]['system_prompt'] + calls[0]['prompt']
        assert PRODUCTION_TEST in text
        assert 'assert mul(2, 3) == 7' in text
        assert TEST_MUL in text and OTHER_TEST in text
        for secret in (CANDIDATE, CANDIDATE_MODEL, CANDIDATE_CELL):
            assert secret not in text

    async def test_an_items_changed_support_files_are_shown_as_original_and_adapted(self):
        conftest = 'pkg/tests/conftest.py'
        original = 'from calc import mul\n'
        adapted = 'from calc import multiply as mul\n'
        item = AuditItem(
            TEST_MUL, TEST_PATH, PRODUCTION_TEST, PRODUCTION_TEST, support=(AuditedFile(conftest, original, adapted),),
        )
        invoke, calls = _recording_invoke(answered(_marks((TEST_MUL, 'not_weakened'))))

        await CodexTestAuditor(invoke=invoke).audit(AuditRequest((item,)))

        prompt = calls[0]['prompt']
        assert f'Production original of {conftest}\n```python\n{original}' in prompt
        assert f'Adapted {conftest}\n```python\n{adapted}' in prompt

    async def test_each_item_gets_its_mark(self):
        invoke, _calls = _recording_invoke(answered(_marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'not_weakened'))))

        outcome = await CodexTestAuditor(invoke=invoke).audit(_audit_request())

        assert isinstance(outcome, Scored)
        assert outcome.value.marks[TEST_MUL].verdict is AuditVerdict.WEAKENED
        assert outcome.value.marks[OTHER_TEST].verdict is AuditVerdict.NOT_WEAKENED

    @pytest.mark.parametrize(
        'payload',
        [
            _marks((TEST_MUL, 'weakened')),
            _marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'unmeasured')),
            _marks((TEST_MUL, 'weakened'), (OTHER_TEST, 'not_weakened'), ('x::y', 'weakened')),
        ],
    )
    async def test_an_answer_missing_an_item_or_off_vocabulary_is_unmeasured(self, payload):
        invoke, _calls = _recording_invoke(answered(payload))

        outcome = await CodexTestAuditor(invoke=invoke).audit(_audit_request())

        assert isinstance(outcome, Unmeasured)
        assert outcome.stage is MeasurementStage.LANDED_TEST_AUDITOR


@pytest.mark.asyncio
async def test_chatgpt_login_runner_drops_only_the_codex_credentials_and_forwards_the_rest():
    inner = _RecordingRunner()
    env = {'OPENAI_API_KEY': 'k1', 'CODEX_API_KEY': 'k2', 'CODEX_ACCESS_TOKEN': 'k3', 'HOME': '/home/x'}

    await chatgpt_login_runner(inner)(
        ['codex', 'exec', '-'], Path('/w'), env, backend='codex', model='m', timeout_seconds=9.0, stdin_data=b'in',
    )

    ((cmd, cwd, forwarded), kwargs) = inner.calls[0]
    assert forwarded == {'HOME': '/home/x'}
    assert (cmd, cwd) == (['codex', 'exec', '-'], Path('/w'))
    assert kwargs == {'backend': 'codex', 'model': 'm', 'timeout_seconds': 9.0, 'stdin_data': b'in'}
    assert 'OPENAI_API_KEY' in env


def test_each_reader_declares_its_own_measurement_stage():
    assert MeasurementStage.LANDED_TEST_ADAPTER.value == 'landed_test_adapter'
    assert MeasurementStage.LANDED_TEST_AUDITOR.value == 'landed_test_auditor'


class TestApplyEdits:
    def test_each_old_is_replaced_once_in_order(self):
        edits = (FileEdit(TEST_PATH, 'import mul', 'import multiply as mul', 'w'), FileEdit(TEST_PATH, '== 6', '== 6', 'w'))

        assert apply_edits(PRODUCTION_TEST, edits) == PRODUCTION_TEST.replace('import mul', 'import multiply as mul')

    @pytest.mark.parametrize(('old', 'times'), [('absent', '0 times'), ('mul', '3 times')])
    def test_an_old_that_does_not_occur_exactly_once_is_refused(self, old, times):
        with pytest.raises(ValueError, match=times):
            apply_edits(PRODUCTION_TEST, (FileEdit(TEST_PATH, old, 'x', 'w'),))
