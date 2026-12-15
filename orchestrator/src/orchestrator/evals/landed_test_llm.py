"""The landed-test check's two blinded LLM readers: the Claude adapter and the codex auditor.

Their rules and parameters are pre-registered in plans/live-shadow-eval-prd.md
§"Production's landed tests (task 11772)". What each reader is handed is
blinded: no request type has a field for the arm's candidate, model or cell,
so no prompt can name it, and the adapter's working directory is a blinded
tree. The adapter reads that tree with read-only tools and answers with
edits and per-test rulings; the auditor is shown only production's file
texts and the adapted ones, in a fresh empty directory, on the ChatGPT login.

The filesystem is not confined. Read, Glob and Grep accept absolute paths,
the OS sandbox confines writes only, and codex loads the MCP servers in
``~/.codex/config.toml`` (an empty ``mcp_config`` adds no override that
removes them). A reader that went looking outside its directory could find
artifacts that name candidates.
"""

from __future__ import annotations

import functools
import json
import tempfile
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Protocol

from shared.cli_invoke import (
    AgentResult,
    CliRunner,
    SubprocessResult,
    no_mcp_servers_config,
    run_cli_subprocess,
)
from shared.git_async import run_git

from orchestrator.agents.invoke import CODEX_CREDENTIAL_VARS, invoke_agent
from orchestrator.evals.configs import CODEX_SOL_MODEL
from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    AuditMark,
    AuditVerdict,
    FileEdit,
    TestRun,
)
from orchestrator.evals.measurement import (
    MeasurementStage,
    Scored,
    Unmeasured,
    json_answer,
    measured_call,
)

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

ADAPTER_MODEL = 'opus'
ADAPTER_EFFORT = 'high'
ADAPTER_BUDGET_USD = 5.0
ADAPTER_MAX_TURNS = 40
AUDITOR_BACKEND = 'codex'
AUDITOR_EFFORT = 'high'
AUDITOR_BUDGET_USD = 5.0
AUDITOR_MAX_TURNS = 20
AUDITOR_TIMEOUT_SECS = 1800.0
READ_ONLY_TOOLS = ('Read', 'Glob', 'Grep')
WRITE_AND_REACH_TOOLS = ('Bash', 'Edit', 'Write', 'NotebookEdit', 'WebFetch', 'WebSearch', 'Task', 'Agent')

Invoke = Callable[..., Awaitable[AgentResult]]

_EDIT_SCHEMA = {
    'type': 'object',
    'properties': {
        'path': {'type': 'string'},
        'old': {'type': 'string'},
        'new': {'type': 'string'},
        'why': {'type': 'string'},
    },
    'required': ['path', 'old', 'new', 'why'],
    'additionalProperties': False,
}
_RULING_SCHEMA = {
    'type': 'object',
    'properties': {
        'node_id': {'type': 'string'},
        'verdict': {'type': 'string', 'enum': [verdict.value for verdict in AdapterVerdict]},
        'reason': {'type': 'string'},
        'internal': {'type': 'string'},
    },
    'required': ['node_id', 'verdict', 'reason', 'internal'],
    'additionalProperties': False,
}
ADAPTER_SCHEMA = {
    'type': 'object',
    'properties': {
        'edits': {'type': 'array', 'items': _EDIT_SCHEMA},
        'rulings': {'type': 'array', 'items': _RULING_SCHEMA},
    },
    'required': ['edits', 'rulings'],
    'additionalProperties': False,
}

ADAPTER_SYSTEM_PROMPT = """\
You adapt a software project's production tests to an implementation of the
same task. The implementation is the repository in your working directory;
read it with Read, Glob and Grep. You cannot run tests or change files: you
answer with exact edits, which are applied for you and then the tests are
re-run.

You MAY change HOW a test reaches the code: imports, names, call signatures,
fixtures and setup.
You may NOT change WHAT a test asserts: expected values, the behaviour
checked, or the cases covered. Never weaken, loosen, remove or skip an
assertion, and never change an expected value.

For every offered test give exactly one ruling:
- adapted: you supply the exact edits that let it reach this implementation,
  and say why in `reason`;
- not_portable: the test reaches an internal this implementation does not
  have; name that internal in `internal`;
- left_as_is: the failure is a real behavioural difference, not a reach
  problem.

Each edit replaces `old`, which must occur exactly once in the file as shown,
with `new`. Edit only the files shown. `internal` is empty unless the
verdict is not_portable.
"""

AUDITOR_SYSTEM_PROMPT = """\
You audit adaptations of production tests. Each item shows a production test
file and an adapted version of it, and names one test in it. An adapter was
allowed to change HOW the test reaches the code under test (imports, names,
call signatures, fixtures and setup) and forbidden to change WHAT it asserts
(expected values, the behaviour checked, the cases covered).

An item may also show test-support files (conftest.py, helpers) the adapter
changed, each as production's original and the adapted version; the named
test reaches them through fixtures and imports.

Mark the named test `weakened` when its adapted version, with those support
files, asserts less than the original: an expected value changed, an
assertion removed, loosened or made unreachable, a case dropped, or different
behaviour checked. Otherwise mark it `not_weakened`. Give a one-sentence
reason for each.

Reply with only a JSON object, no prose and no code fence:
{"marks": [{"node_id": "...", "verdict": "weakened" | "not_weakened", "reason": "..."}]}
with exactly one mark per item.
"""


@dataclass(frozen=True)
class TestFileView:
    """A production test or test-support file as the adapter sees it this round: its current text."""

    __test__ = False

    path: str
    source: str


@dataclass(frozen=True)
class OfferedTest:
    node_id: str
    run: TestRun


@dataclass(frozen=True)
class AdaptRequest:
    """One adapter round over a blinded tree; it carries nothing that names the arm."""

    tree: Path
    round: int
    files: tuple[TestFileView, ...]
    offered: tuple[OfferedTest, ...]


@dataclass(frozen=True)
class AdapterAnswer:
    edits: tuple[FileEdit, ...]
    rulings: tuple[AdapterRuling, ...]

    def ruling_for(self, node_id: str) -> AdapterRuling:
        return next(ruling for ruling in self.rulings if ruling.node_id == node_id)


@dataclass(frozen=True)
class AuditedFile:
    """A test-support file the adapter changed: production's text and the adapted one."""

    path: str
    original_source: str
    adapted_source: str


@dataclass(frozen=True)
class AuditItem:
    """One adapted test for the auditor: production's text of its file and the adapted one, and changed support files."""

    node_id: str
    path: str
    original_source: str
    adapted_source: str
    support: tuple[AuditedFile, ...] = ()


@dataclass(frozen=True)
class AuditRequest:
    items: tuple[AuditItem, ...]


@dataclass(frozen=True)
class AuditAnswer:
    marks: Mapping[str, AuditMark]


class TestAdapter(Protocol):
    __test__ = False

    async def adapt(self, request: AdaptRequest) -> Scored[AdapterAnswer] | Unmeasured: ...


class TestAuditor(Protocol):
    __test__ = False

    async def audit(self, request: AuditRequest) -> Scored[AuditAnswer] | Unmeasured: ...


def apply_edits(source: str, edits: tuple[FileEdit, ...]) -> str:
    """*source* with each edit applied in order; each ``old`` must occur exactly once when applied."""
    for edit in edits:
        count = source.count(edit.old)
        if count != 1:
            raise ValueError(f'edit old occurs {count} times in {edit.path!r}, not once: {edit.old!r}')
        source = source.replace(edit.old, edit.new, 1)
    return source


class ClaudeTestAdapter:
    """The adapter: a read-only Claude opus agent in the blinded tree, answering through an output schema."""

    def __init__(self, *, invoke: Invoke = invoke_agent, usage_gate: UsageGate | None = None) -> None:
        self._invoke = invoke
        self._usage_gate = usage_gate

    async def adapt(self, request: AdaptRequest) -> Scored[AdapterAnswer] | Unmeasured:
        return await measured_call(
            self._invoke,
            functools.partial(parse_adapter_answer, request=request),
            stage=MeasurementStage.LANDED_TEST_ADAPTER,
            backend='claude',
            usage_gate=self._usage_gate,
            label=f'Landed-test adapter, round {request.round}',
            prompt=adapter_prompt(request),
            system_prompt=ADAPTER_SYSTEM_PROMPT,
            cwd=request.tree,
            model=ADAPTER_MODEL,
            effort=ADAPTER_EFFORT,
            max_budget_usd=ADAPTER_BUDGET_USD,
            max_turns=ADAPTER_MAX_TURNS,
            allowed_tools=list(READ_ONLY_TOOLS),
            disallowed_tools=list(WRITE_AND_REACH_TOOLS),
            output_schema=ADAPTER_SCHEMA,
            mcp_config=no_mcp_servers_config(),
            strict_mcp_config=True,
            setting_sources=[],
        )


def adapter_prompt(request: AdaptRequest) -> str:
    offered = '\n\n'.join(
        f'### `{test.node_id}`: {_run_summary(test.run)}\n```\n{test.run.detail}\n```' for test in request.offered
    )
    files = '\n\n'.join(f'### {view.path}\n```python\n{view.source}\n```' for view in request.files)
    return (
        f'Round {request.round}. These production tests did not pass against the implementation in your '
        f'working directory, for the reasons shown.\n\n## Offered tests\n\n{offered}\n\n'
        f'## Production test and test-support files, as they stand now\n\n{files}\n\n'
        'Rule on every offered test, and give the edits for every test you rule adapted.'
    )


def _run_summary(run: TestRun) -> str:
    kind = run.cause if run.cause is not None else run.failure
    return f'{run.outcome.value} ({kind.value})' if kind is not None else run.outcome.value


def parse_adapter_answer(result: AgentResult, request: AdaptRequest) -> AdapterAnswer:
    """The adapter's answer, validated against the files and tests *request* offered."""
    payload = json_answer(result)
    edits = tuple(FileEdit(edit['path'], edit['old'], edit['new'], edit['why']) for edit in payload['edits'])
    rulings = tuple(_ruling(entry) for entry in payload['rulings'])
    _check_edits(edits, request)
    _check_rulings(rulings, request)
    return AdapterAnswer(edits, rulings)


def _ruling(entry: Mapping[str, Any]) -> AdapterRuling:
    verdict = AdapterVerdict(entry['verdict'])
    internal = (entry.get('internal') or '') if verdict is AdapterVerdict.NOT_PORTABLE else ''
    return AdapterRuling(entry['node_id'], verdict, entry['reason'], internal)


def _check_edits(edits: tuple[FileEdit, ...], request: AdaptRequest) -> None:
    sources = {view.path: view.source for view in request.files}
    strays = sorted({edit.path for edit in edits} - sources.keys())
    if strays:
        raise ValueError(f'edit to a file not offered: {strays!r}')
    for path, source in sources.items():
        apply_edits(source, tuple(edit for edit in edits if edit.path == path))


def _check_rulings(rulings: tuple[AdapterRuling, ...], request: AdaptRequest) -> None:
    ruled = [ruling.node_id for ruling in rulings]
    offered = {test.node_id for test in request.offered}
    repeated = sorted({node_id for node_id in ruled if ruled.count(node_id) > 1})
    if repeated:
        raise ValueError(f'rules more than once on {repeated!r}')
    unknown = sorted(set(ruled) - offered)
    if unknown:
        raise ValueError(f'ruling on a test not offered: {unknown!r}')
    missing = sorted(offered - set(ruled))
    if missing:
        raise ValueError(f'omits offered test(s): {missing!r}')


class CodexTestAuditor:
    """The auditor: gpt-6.2-sol on codex, read-only, in a fresh empty directory, on the ChatGPT login."""

    def __init__(
        self, *, invoke: Invoke = invoke_agent, usage_gate: UsageGate | None = None,
        cli_runner: CliRunner = run_cli_subprocess,
    ) -> None:
        self._invoke = invoke
        self._usage_gate = usage_gate
        self._runner = chatgpt_login_runner(cli_runner)

    async def audit(self, request: AuditRequest) -> Scored[AuditAnswer] | Unmeasured:
        with tempfile.TemporaryDirectory(prefix='landed-audit-') as empty:
            cwd = Path(empty)
            await _init_empty_repo(cwd)
            return await measured_call(
                self._invoke,
                functools.partial(parse_audit_answer, request=request),
                stage=MeasurementStage.LANDED_TEST_AUDITOR,
                backend=AUDITOR_BACKEND,
                usage_gate=self._usage_gate,
                label=f'Landed-test auditor, {len(request.items)} item(s)',
                prompt=auditor_prompt(request),
                system_prompt=AUDITOR_SYSTEM_PROMPT,
                cwd=cwd,
                model=CODEX_SOL_MODEL,
                effort=AUDITOR_EFFORT,
                max_budget_usd=AUDITOR_BUDGET_USD,
                max_turns=AUDITOR_MAX_TURNS,
                timeout_seconds=AUDITOR_TIMEOUT_SECS,
                allowed_tools=list(READ_ONLY_TOOLS),
                runner=self._runner,
            )


async def _init_empty_repo(cwd: Path) -> None:
    """Make *cwd* an empty git repo: ``codex exec`` refuses a directory outside one."""
    result = await run_git(['git', 'init', '-q'], cwd=cwd)
    if not result.ok:
        raise RuntimeError(f'git init -q failed in {cwd} (rc={result.returncode}): {result.stderr.strip()}')


def auditor_prompt(request: AuditRequest) -> str:
    items = '\n\n'.join(
        f'## Item {number}: `{item.node_id}`\n\n'
        + '\n\n'.join(_original_and_adapted(file) for file in (item, *item.support))
        for number, item in enumerate(request.items, start=1)
    )
    return f'{items}\n\nMark each item. Items to mark: {json.dumps([item.node_id for item in request.items])}'


def _original_and_adapted(file: AuditItem | AuditedFile) -> str:
    return (
        f'### Production original of {file.path}\n```python\n{file.original_source}\n```\n\n'
        f'### Adapted {file.path}\n```python\n{file.adapted_source}\n```'
    )


def parse_audit_answer(result: AgentResult, request: AuditRequest) -> AuditAnswer:
    """The auditor's marks, one per item of *request*; an unmeasured or extra mark is refused."""
    marks: dict[str, AuditMark] = {}
    for entry in json_answer(result)['marks']:
        node_id = entry['node_id']
        verdict = AuditVerdict(entry['verdict'])
        if verdict is AuditVerdict.UNMEASURED:
            raise ValueError(f'mark {verdict.value!r} is not an audit verdict ({node_id!r})')
        if node_id in marks:
            raise ValueError(f'marks {node_id!r} more than once')
        marks[node_id] = AuditMark(verdict, str(entry['reason']))
    expected = {item.node_id for item in request.items}
    unknown = sorted(marks.keys() - expected)
    if unknown:
        raise ValueError(f'mark for an item not offered: {unknown!r}')
    missing = sorted(expected - marks.keys())
    if missing:
        raise ValueError(f'omits item(s): {missing!r}')
    return AuditAnswer(MappingProxyType(marks))


def chatgpt_login_runner(inner: CliRunner = run_cli_subprocess) -> CliRunner:
    """*inner* with codex's credential variables removed from the env it is handed.

    ``agents/invoke.py::_invoke_codex`` keeps them in the codex child's env;
    without them codex can only authenticate with the ``~/.codex`` ChatGPT
    login, never an API key.
    """

    async def run(cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        login_only = {name: value for name, value in env.items() if name not in CODEX_CREDENTIAL_VARS}
        return await inner(cmd, cwd, login_only, **kwargs)

    return run
