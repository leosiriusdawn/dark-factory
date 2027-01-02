"""A stand-in for the claude CLI that reviews: the real CLI's files, tool servers and exits, without a model.

``install`` writes an executable that a test points ``CLAUDE_BINARY`` at. Each
run writes the transcript the CLI would, may call the tools of whatever servers
its ``--mcp-config`` names (over real MCP stdio), its review's verdict-tools
among them, and prints a result envelope. ``FakeReview`` says how a run behaves.
"""

from __future__ import annotations

import dataclasses
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from _markup_corpus import corpus_specimen

__all__ = ['CLI_VERSION', 'FakeReview', 'cli_runs', 'executable', 'install', 'tool_log']

#: A measured argument the markup guard cannot repair, so verdict-tools refuses it and spools a record.
_UNREPAIRABLE_SUMMARY: str = corpus_specimen('toolu_012YjuXbKZAMwNAo9WR4Pvjx')['value']

SUMMARY = 'reviewed by the fake'
CLI_VERSION = '2.1.302'


@dataclass(frozen=True, kw_only=True)
class FakeReview:
    """How one installed CLI behaves, the same on every run."""

    state: Path
    """Where a run logs itself and reports its processes; a relative path is under the run's own cwd."""
    rejections: int = 0
    """The first runs, this many, refuse their input as the CLI does and write nothing but their log line."""
    caps: int = 0
    """The first runs after the rejected ones, this many, call a tool and then end on a usage cap, submitting nothing."""
    tool_calls: tuple[tuple[str, str, dict[str, Any]], ...] = ()
    """The server, tool and arguments of each call made, one after another, before the review is submitted."""
    submits: bool = True
    transcript_dir: str | None = None
    """The encoded-cwd directory of the transcript; None derives it from the run's cwd."""
    waits_for: Path | None = None
    """A path that must exist before the run submits and exits; relative like ``state``."""
    hangs: bool = False
    lingers: bool = False
    """Once the review is submitted, never exit."""
    fails: bool = False
    """Once the review is submitted, end as a failed run."""
    ignores_sigterm: bool = False
    writes_no_turn: bool = False
    """The transcript opens the session and holds no assistant turn."""
    leaves_descendant: bool = False
    """Start a sleeping python in a session of its own, and never stop it."""
    edits: str | None = None
    """A tracked file, relative to the cwd, changed before the review is submitted."""
    leaks_markup: bool = False
    """Also submit a review whose summary holds tool-call markup, which verdict-tools refuses and spools."""
    prints_credential: bool = False
    """Write the credential into the transcript and the result text."""
    expected_credential_sha256: str | None = None


def install(path: Path, review: FakeReview) -> Path:
    """Write a CLI that behaves as *review* at *path*, with its behaviour as JSON beside it."""
    behaviour = {
        **dataclasses.asdict(review),
        'summary': SUMMARY,
        'version': CLI_VERSION,
        'leaked_summary': _UNREPAIRABLE_SUMMARY if review.leaks_markup else None,
    }
    executable(path, f'#!{sys.executable}\n{_SCRIPT}')
    path.with_name(path.name + '.json').write_text(json.dumps(behaviour, default=os.fspath))
    return path


def executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


def cli_runs(state: Path) -> list[dict[str, Any]]:
    """One record per run that got as far as its behaviour.

    Its argv, prompt, pid, descendant pid, credential match, the text of its
    ``--mcp-config`` and its environment without the credential.
    """
    log = state / 'runs.jsonl'
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def tool_log(state: Path) -> list[dict[str, Any]]:
    """What the run's tool servers said: of each the names it ``listed``, then the whole ``answer`` to every call."""
    log = state / 'tools.jsonl'
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


_SCRIPT = r'''
import hashlib, json, os, pathlib, re, signal, subprocess, sys, time

behaviour = json.loads(pathlib.Path(__file__ + '.json').read_text())
if sys.argv[1:] == ['--version']:
    sys.exit(print(behaviour['version'], '(Claude Code)'))
argv, prompt = sys.argv[1:], sys.stdin.read()
credential = os.environ.get('CLAUDE_CODE_OAUTH_TOKEN', '')
if behaviour['ignores_sigterm']:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

state = pathlib.Path(behaviour['state'])
state.mkdir(parents=True, exist_ok=True)
runs = state / 'runs.jsonl'
run = len(runs.read_text().splitlines()) if runs.exists() else 0
rejected = run < behaviour['rejections']
capped = not rejected and run < behaviour['rejections'] + behaviour['caps']


def flag(name):
    return argv[argv.index(name) + 1]


resumes = '--resume' in argv
session = None if rejected else flag('--resume' if resumes else '--session-id')


def write_transcript():
    directory = behaviour['transcript_dir'] or re.sub('[^A-Za-z0-9]', '-', os.getcwd())
    transcript = pathlib.Path(os.environ['CLAUDE_CONFIG_DIR'], 'projects', directory, session + '.jsonl')
    transcript.parent.mkdir(parents=True, exist_ok=True)
    text = 'ok ' + credential if behaviour['prints_credential'] else 'ok'
    content = [{'type': 'text', 'text': text}]
    if capped:
        content.append({'type': 'tool_use', 'id': 't1', 'name': 'Read', 'input': {}})
    records = [{'type': 'system', 'subtype': 'init', 'sessionId': session}]
    if not behaviour['writes_no_turn']:
        records.append({'type': 'assistant', 'sessionId': session, 'message': {
            'id': 'm%d' % run, 'role': 'assistant', 'model': 'claude-opus-5', 'content': content}})
    with transcript.open('a' if resumes else 'w') as log:
        log.write(''.join(json.dumps(record) + '\n' for record in records))


def start_descendant():
    nobody = subprocess.DEVNULL
    return subprocess.Popen(
        [sys.executable, '-c', 'import time; time.sleep(3600)'],
        start_new_session=True, stdin=nobody, stdout=nobody, stderr=nobody).pid


def log_run(descendant):
    expected = behaviour['expected_credential_sha256']
    with runs.open('a') as log:
        log.write(json.dumps({
            'argv': argv, 'prompt': prompt, 'pid': os.getpid(), 'descendant': descendant,
            'credential_matches': None if expected is None
            else hashlib.sha256(credential.encode()).hexdigest() == expected,
            'mcp_config': pathlib.Path(flag('--mcp-config')).read_text() if '--mcp-config' in argv else None,
            'environment': {k: v for k, v in os.environ.items() if k != 'CLAUDE_CODE_OAUTH_TOKEN'},
        }) + '\n')


class ToolServer:
    def __init__(self, name):
        server = json.loads(pathlib.Path(flag('--mcp-config')).read_text())['mcpServers'][name]
        self.name, self.asked = name, 0
        self.child = subprocess.Popen(
            [server['command'], *server['args']], env={**os.environ, **server.get('env', {})},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.ask('initialize', {
            'protocolVersion': '2025-03-26', 'capabilities': {}, 'clientInfo': {'name': 'fake', 'version': '1'}})
        self.tell({'method': 'notifications/initialized'})

    def tell(self, message):
        self.child.stdin.write(json.dumps({'jsonrpc': '2.0', **message}) + '\n')
        self.child.stdin.flush()

    def ask(self, method, params):
        self.asked += 1
        self.tell({'id': self.asked, 'method': method, 'params': params})
        for line in self.child.stdout:
            if (answer := json.loads(line)).get('id') == self.asked:
                return answer
        sys.exit('%s closed before answering %s' % (self.name, method))

    def call(self, tool, arguments):
        return self.ask('tools/call', {'name': tool, 'arguments': arguments})

    def close(self):
        self.child.stdin.close()
        self.child.wait()


def submit_reviews(*summaries):
    server = ToolServer('verdict-tools')
    for summary in summaries:
        server.call('submit_review_verdict', {
            'reviewer': 'reviewer_comprehensive', 'verdict': 'PASS', 'issues': [], 'summary': summary})
    server.close()


def call_tools(calls):
    servers = {name: ToolServer(name) for name in dict.fromkeys(name for name, _, _ in calls)}
    with (state / 'tools.jsonl').open('a') as log:
        for name, server in servers.items():
            listed = server.ask('tools/list', {}).get('result', {}).get('tools', [])
            log.write(json.dumps({'server': name, 'listed': [tool['name'] for tool in listed]}) + '\n')
        for name, tool, arguments in calls:
            log.write(json.dumps({
                'server': name, 'tool': tool, 'answer': servers[name].call(tool, arguments)}) + '\n')
    for server in servers.values():
        server.close()


if rejected:
    log_run(None)
    sys.exit('Error: Input must be provided either through stdin or as a prompt argument when using --print')
write_transcript()
log_run(start_descendant() if behaviour['leaves_descendant'] else None)
while behaviour['hangs'] or (behaviour['waits_for'] and not pathlib.Path(behaviour['waits_for']).exists()):
    time.sleep(0.05)
if behaviour['edits']:
    with open(behaviour['edits'], 'a') as edited:
        edited.write('changed by the reviewer\n')
if behaviour['tool_calls'] and not capped:
    call_tools(behaviour['tool_calls'])
if behaviour['submits'] and not capped:
    submit_reviews(*filter(None, (behaviour['leaked_summary'], behaviour['summary'])))
while behaviour['lingers']:
    time.sleep(0.05)
said = 'submitted ' + credential if behaviour['prints_credential'] else 'submitted'
if capped:
    said = "You've hit your usage limit"
failed = capped or behaviour['fails']
print(json.dumps({
    'type': 'result', 'subtype': 'success', 'is_error': failed, 'result': said,
    'session_id': session, 'num_turns': 1, 'total_cost_usd': 0.25 * (1 + resumes), 'duration_ms': 5}))
sys.exit(1 if failed else 0)
'''
