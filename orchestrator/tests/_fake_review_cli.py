"""A stand-in for the claude CLI that reviews: the real CLI's files, tool servers and exits, without a model.

``install`` writes an executable that a test points ``CLAUDE_BINARY`` at. Each
run writes the transcript the CLI would, may submit a review through whatever
verdict-tools server its ``--mcp-config`` names (over real MCP stdio) and
prints a result envelope. ``FakeReview`` says how a run behaves.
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

__all__ = ['CLI_VERSION', 'FakeReview', 'cli_runs', 'executable', 'install']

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
    submits: bool = True
    transcript_dir: str | None = None
    """The encoded-cwd directory of the transcript; None derives it from the run's cwd."""
    waits_for: Path | None = None
    """A path that must exist before the run submits and exits; relative like ``state``."""
    hangs: bool = False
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
    """One record per run that got as far as its behaviour: argv, prompt, pid, descendant pid, credential match."""
    log = state / 'runs.jsonl'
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
rejected = (len(runs.read_text().splitlines()) if runs.exists() else 0) < behaviour['rejections']


def flag(name):
    return argv[argv.index(name) + 1]


def write_transcript():
    session = flag('--session-id')
    directory = behaviour['transcript_dir'] or re.sub('[^A-Za-z0-9]', '-', os.getcwd())
    transcript = pathlib.Path(os.environ['CLAUDE_CONFIG_DIR'], 'projects', directory, session + '.jsonl')
    transcript.parent.mkdir(parents=True, exist_ok=True)
    text = 'ok ' + credential if behaviour['prints_credential'] else 'ok'
    records = [{'type': 'system', 'subtype': 'init', 'sessionId': session}]
    if not behaviour['writes_no_turn']:
        records.append({'type': 'assistant', 'sessionId': session, 'message': {
            'id': 'm1', 'role': 'assistant', 'model': 'claude-opus-5', 'content': [{'type': 'text', 'text': text}]}})
    transcript.write_text(''.join(json.dumps(record) + '\n' for record in records))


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
        }) + '\n')


def submit_reviews(*summaries):
    server = json.loads(pathlib.Path(flag('--mcp-config')).read_text())['mcpServers']['verdict-tools']
    child = subprocess.Popen(
        [server['command'], *server['args']], env={**os.environ, **server.get('env', {})},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def ask(request, method, params):
        child.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': request, 'method': method, 'params': params}) + '\n')
        child.stdin.flush()
        if not any(json.loads(line).get('id') == request for line in child.stdout):
            sys.exit('the verdict server closed before answering ' + method)

    ask(1, 'initialize', {
        'protocolVersion': '2025-03-26', 'capabilities': {}, 'clientInfo': {'name': 'fake', 'version': '1'}})
    child.stdin.write(json.dumps({'jsonrpc': '2.0', 'method': 'notifications/initialized'}) + '\n')
    for request, summary in enumerate(summaries, start=2):
        ask(request, 'tools/call', {'name': 'submit_review_verdict', 'arguments': {
            'reviewer': 'reviewer_comprehensive', 'verdict': 'PASS', 'issues': [], 'summary': summary}})
    child.stdin.close()
    child.wait()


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
if behaviour['submits']:
    submit_reviews(*filter(None, (behaviour['leaked_summary'], behaviour['summary'])))
print(json.dumps({
    'type': 'result', 'subtype': 'success', 'is_error': False,
    'result': 'submitted ' + credential if behaviour['prints_credential'] else 'submitted',
    'session_id': flag('--session-id'), 'num_turns': 1, 'total_cost_usd': 0.25, 'duration_ms': 5}))
'''
