"""The fixture project's verify command, run from its root as ``python3 verify.py``.

Without $DF_VERIFY_UNITS it runs the workspace's tests with ``cargo nextest run`` and exits with its
status. In a test-unit cache session (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The
calls) it makes the calls a project makes: it asks ``begin`` which programs to build and writes its
answer on stderr, builds the tests, lists them, tells ``open`` the pass, runs each test as nextest
would start it under ``$DF_VERIFY_UNITS run``, and always calls ``close``. Its one ``cargo build``
builds every program together whatever begin answered, which A8.4 allows: open counts each as built.

It uses the standard library only, as a project's own verify would: it knows the calls, not the
cache's code.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

CHECKOUT = Path(__file__).resolve().parent
POLICY = CHECKOUT / 'policy.toml'
BUILD_PASS = 'debug'
#: The nextest filter every verify runs: none, so every test.
STANDING_FILTER: tuple[str, ...] = ()
#: How long begin or open may take before every unit just runs: units/open_pass.py::CALL_DEADLINE_SECONDS.
CALL_DEADLINE_SECONDS = 120
#: What this verify writes on stderr before begin's answer.
BEGIN_ANSWERED = 'verify.py: begin answered '
#: What decides how a test is started apart from the test: this file, which starts every test.
LAUNCH = {'files': ['verify.py'], 'facts': {}}


def main() -> int:
    client = os.environ.get('DF_VERIFY_UNITS')
    if not client:
        return subprocess.run(['cargo', 'nextest', 'run', '--locked', *STANDING_FILTER], cwd=CHECKOUT).returncode
    try:
        return _verify_in_session(client)
    finally:
        subprocess.run([client, 'close'], cwd=CHECKOUT)


def _verify_in_session(client: str) -> int:
    answer = _call(client, 'begin', _begin_document())
    if answer is not None:
        print(f'{BEGIN_ANSWERED}{answer.strip()}', file=sys.stderr)
    built = subprocess.run(['cargo', 'build', '--tests', '--locked'], cwd=CHECKOUT)
    if built.returncode != 0:
        return built.returncode
    listed = subprocess.run(
        ['cargo', 'nextest', 'list', '--locked', '--message-format', 'json', *STANDING_FILTER],
        cwd=CHECKOUT, capture_output=True, text=True,
    )
    if listed.returncode != 0:
        sys.stderr.write(listed.stderr)
        return listed.returncode
    suites = json.loads(listed.stdout)['rust-suites'].values()
    _call(client, 'open', _programs_document(suites))
    failed = [unit for suite in suites for unit in _matching_tests(suite) if not _ran(client, suite, unit)]
    for test in failed:
        print(f'verify.py: {test} failed', file=sys.stderr)
    return 1 if failed else 0


def _begin_document() -> dict:
    """The pass's programs before its build: each test target of the workspace, by the binary id
    nextest will give it."""
    metadata = json.loads(subprocess.run(
        ['cargo', 'metadata', '--locked', '--no-deps', '--format-version', '1'],
        cwd=CHECKOUT, capture_output=True, text=True, check=True,
    ).stdout)
    facts, selection = _facts(), _selection()
    return _document([
        {'program': f'{binary_id}@{BUILD_PASS}', 'selection': selection, 'facts': facts}
        for binary_id in _binary_ids(metadata)
    ])


def _binary_ids(metadata) -> list[str]:
    """nextest's binary id of each test target of the fixture's kinds: a library's is its package's
    name, an integration test's ``<package>::<target>``."""
    ids: list[str] = []
    for package in metadata['packages']:
        for target in package['targets']:
            if 'lib' in target['kind'] and target['test']:
                ids.append(package['name'])
            elif target['kind'] == ['test']:
                ids.append(f'{package["name"]}::{target["name"]}')
    return ids


def _programs_document(suites) -> dict:
    facts, selection = _facts(), _selection()
    return _document([
        {
            'program': _program(suite), 'selection': selection, 'facts': facts,
            'path': suite['binary-path'], 'tests': _matching_tests(suite),
            'inputs': [*_dep_info_sources(Path(suite['binary-path'])), 'Cargo.toml', 'Cargo.lock'],
            'input_dirs': [_in_checkout(Path(suite['cwd']))], 'input_env': {},
        }
        for suite in suites
    ])


def _document(programs: list[dict]) -> dict:
    return {'schema': 'df.verify-programs/1', 'class': 'rust', 'launch': LAUNCH, 'programs': programs}


def _facts() -> dict:
    return {'rustc': _rustc_version(), 'packages': 'workspace'}


def _selection() -> str:
    return hashlib.sha256(json.dumps(list(STANDING_FILTER)).encode()).hexdigest()


def _call(client: str, call: str, document: dict) -> str | None:
    """Tells *call* (begin or open) the pass and returns its answer; a failed or late call answers
    None, and then every program is built and every unit runs."""
    with tempfile.NamedTemporaryFile('w', suffix='.json', prefix='programs-') as programs:
        json.dump(document, programs)
        programs.flush()
        try:
            called = subprocess.run(
                [client, call, '--programs', programs.name, '--policy', str(POLICY)],
                cwd=CHECKOUT, capture_output=True, text=True, timeout=CALL_DEADLINE_SECONDS,
            )
        except subprocess.TimeoutExpired:
            print(f'verify.py: {call} was late; every unit runs', file=sys.stderr)
            return None
    if called.returncode != 0:
        print(f'verify.py: {call} failed; every unit runs: {called.stderr}', file=sys.stderr)
        return None
    return called.stdout


def _ran(client: str, suite, test: str) -> bool:
    """Runs *test* as nextest starts it, from its suite's directory, under the client."""
    unit = f'{_program(suite)}${test}'
    started = subprocess.run(
        [client, 'run', '--class', 'rust', '--unit', unit, '--attempt', '1', '--policy', str(POLICY), '--',
         suite['binary-path'], '--exact', test, '--nocapture'],
        cwd=suite['cwd'],
    )
    return started.returncode == 0


def _program(suite) -> str:
    return f'{suite["binary-id"]}@{BUILD_PASS}'


def _matching_tests(suite) -> list[str]:
    return [name for name, case in suite['testcases'].items() if case['filter-match']['status'] == 'matches']


def _rustc_version() -> str:
    return subprocess.run(['rustc', '-vV'], capture_output=True, text=True, check=True).stdout


def _dep_info_sources(binary: Path) -> list[str]:
    """The sources cargo's dep-info file beside *binary* names for it, those in the checkout, relative."""
    sources: list[str] = []
    for line in binary.with_name(binary.name + '.d').read_text().splitlines():
        target, colon, dependencies = line.partition(': ')
        if colon and target == str(binary):
            for dependency in dependencies.replace('\\ ', '\0').split():
                path = Path(dependency.replace('\0', ' '))
                if not path.is_absolute() or path.is_relative_to(CHECKOUT):
                    sources.append(_in_checkout(path))
    return sources


def _in_checkout(path: Path) -> str:
    return str((CHECKOUT / path).resolve().relative_to(CHECKOUT))


if __name__ == '__main__':
    sys.exit(main())
