"""What an agent host is asked, and what it answers (orchestrator/agent_host_probe.py).

The questions are asked of this machine, in process, over temporary roots and
an explicit environment whose PATH starts with fake executables.
"""

from __future__ import annotations

import getpass
import json
import os
import pwd
import shlex
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _var_tmp_scratch import var_tmp_scratch_dir
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agent_host_probe import (
    LOGIN_COMMAND,
    AnswerUnreadable,
    ApprovedFilesError,
    DirectoryFacts,
    HostFacts,
    HostQuestion,
    LoginIdentity,
    SandboxFacts,
    Unread,
    main,
    observe,
    parse_answer,
    parse_login,
    probe_sandbox,
    question_command,
    read_approved_files,
    read_cli_version,
)
from orchestrator.agent_protocol import protocol_identity
from orchestrator.agent_worker_identity import worker_identity

pytestmark = pytest.mark.medium

_CONFINED = SandboxFacts(available=True, confines=True)
_TOKEN = 'sentinel-credential'


def _executable(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f'#!/usr/bin/env bash\n{body}\n')
    path.chmod(0o755)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args], capture_output=True, text=True, check=True,
    ).stdout.strip()


@dataclass(frozen=True)
class _Host:
    """An agent host's directories and tools under one temporary root."""

    root: Path

    @property
    def checkout(self) -> Path:
        return self.root / 'gate'

    @property
    def tools(self) -> Path:
        return self.root / 'tools'

    @property
    def claude_home(self) -> Path:
        return self.root / 'home/.claude'

    @property
    def question(self) -> HostQuestion:
        return HostQuestion(
            worker_root=str(self.root / 'work'), git_target=str(self.root / 'project.git'),
            required_tools=('sometool', 'missingtool'),
        )

    @property
    def environ(self) -> dict[str, str]:
        return {
            'HOME': str(self.root / 'home'), 'PATH': f'{self.tools}:{os.environ["PATH"]}',
            'CLAUDE_BINARY': str(self.tools / 'agent-cli'),
        }

    def observe(self) -> HostFacts:
        return observe(
            self.question, checkout=self.checkout, environ=self.environ, probe_sandbox=lambda _: _CONFINED,
        )

    def answer(self, *argv: str) -> int:
        return main(
            list(argv) or [self.question.model_dump_json()],
            checkout=self.checkout, environ=self.environ, probe_sandbox=lambda _: _CONFINED,
        )


@pytest.fixture
def host(tmp_path: Path) -> _Host:
    host = _Host(tmp_path)
    source = host.checkout / 'orchestrator/src/module.py'
    source.parent.mkdir(parents=True)
    source.write_text('x = 1\n')
    _git(host.checkout, 'init', '-q')
    _git(host.checkout, 'add', '-A')
    _git(host.checkout, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', 'one')
    _git(tmp_path, 'init', '-q', '--bare', str(tmp_path / 'project.git'))
    (tmp_path / 'work').mkdir(mode=0o700)
    host.claude_home.mkdir(parents=True)
    (host.claude_home / 'CLAUDE.md').write_text('be good\n')
    _executable(host.tools / 'agent-cli', 'echo "2.1.302 (Claude Code)"')
    _executable(host.tools / 'sometool', 'true')
    _executable(host.tools / 'systemd-run', 'exit 0')
    _executable(host.tools / 'loginctl', 'echo yes')
    return host


# ---------------------------------------------------------------------------
# who are you
# ---------------------------------------------------------------------------


def test_the_login_command_names_this_machine_and_login():
    answered = subprocess.run(['bash', '-c', LOGIN_COMMAND], capture_output=True, text=True, check=True).stdout

    assert parse_login(answered) == LoginIdentity(
        machine_id=Path('/etc/machine-id').read_text().strip(), principal=getpass.getuser(), uid=os.getuid(),
    )


@pytest.mark.parametrize('stdout', [
    '', 'a' * 32, f'{"a" * 32}\nagent\n', f'{"a" * 32}\nagent\n1000\nextra\n', 'short\nagent\n1000\n',
    f'{"a" * 32}\n\n1000\n', f'{"a" * 32}\nagent\nmany\n', f'Welcome!\n{"a" * 32}\nagent\n1000\n',
])
def test_any_other_login_answer_is_unreadable(stdout: str):
    with pytest.raises(AnswerUnreadable):
        parse_login(stdout)


# ---------------------------------------------------------------------------
# approved files
# ---------------------------------------------------------------------------


@pytest.fixture
def files(tmp_path: Path) -> Path:
    root = tmp_path / 'files'
    (root / 'hooks/lib').mkdir(parents=True)
    for name in ('CLAUDE.md', 'settings.json', 'settings.local.json', 'hooks/guard.sh', 'hooks/lib/common.sh'):
        (root / name).write_text(name)
    (root / 'hooks/guard.sh').chmod(0o755)
    return root


def test_the_approved_set_is_read_by_digest_and_executable_bit(files: Path):
    (files / 'history.jsonl').write_text('not part of the set')

    read = read_approved_files(files)

    assert set(read) == {
        'CLAUDE.md', 'settings.json', 'settings.local.json', 'hooks/guard.sh', 'hooks/lib/common.sh',
    }
    assert [name for name, file in read.items() if file.executable] == ['hooks/guard.sh']
    before = read['CLAUDE.md'].sha256
    (files / 'CLAUDE.md').write_text('changed')
    assert read_approved_files(files)['CLAUDE.md'].sha256 != before


def test_a_directory_with_none_of_them_reads_empty(tmp_path: Path):
    assert read_approved_files(tmp_path) == {}


def _symlink(path: Path) -> None:
    path.symlink_to('/etc/hostname')


@pytest.mark.parametrize('name', ['settings.json', 'hooks/guard.sh', 'hooks/extra'])
@pytest.mark.parametrize('make', [_symlink, os.mkfifo])
def test_anything_but_a_plain_file_among_them_is_refused(files: Path, name: str, make: Callable[[Path], None]):
    (files / name).unlink(missing_ok=True)
    make(files / name)
    with pytest.raises(ApprovedFilesError, match=name):
        read_approved_files(files)


def test_a_symlinked_hooks_directory_is_refused(tmp_path: Path, files: Path):
    (tmp_path / 'other').mkdir()
    (tmp_path / 'other/hooks').symlink_to(files / 'hooks')
    with pytest.raises(ApprovedFilesError, match='hooks'):
        read_approved_files(tmp_path / 'other')


def test_the_operators_own_set_may_hold_nothing_else(files: Path):
    assert read_approved_files(files, only_approved=True) == read_approved_files(files)
    (files / '.credentials.json').write_text(_TOKEN)

    with pytest.raises(ApprovedFilesError, match=r'\.credentials\.json') as excinfo:
        read_approved_files(files, only_approved=True)

    assert _TOKEN not in str(excinfo.value)


def test_an_absent_set_is_refused_only_where_it_is_the_operators(tmp_path: Path):
    assert read_approved_files(tmp_path / 'absent') == {}
    with pytest.raises(ApprovedFilesError, match='absent'):
        read_approved_files(tmp_path / 'absent', only_approved=True)


# ---------------------------------------------------------------------------
# are you ready
# ---------------------------------------------------------------------------


def test_a_prepared_host_is_observed_as_it_is(host: _Host):
    facts = host.observe()

    assert facts.worker == worker_identity(host.checkout)
    assert facts.checkout_modified is False
    assert isinstance(facts.worker_root, DirectoryFacts)
    assert (facts.worker_root.owner, facts.worker_root.mode) == (getpass.getuser(), 0o700)
    assert facts.worker_root.writable
    assert isinstance(facts.free_disk_bytes, int) and facts.free_disk_bytes > 0
    assert facts.cli_version == '2.1.302'
    assert facts.approved_files.files is not None and set(facts.approved_files.files) == {'CLAUDE.md'}
    assert facts.stored_logins == ()
    assert facts.sandbox == _CONFINED
    assert facts.containment.user_scope and facts.containment.linger
    assert facts.tools == {'sometool': str(host.tools / 'sometool'), 'missingtool': None}
    assert facts.repository.is_repository and facts.repository.writable


def test_a_login_without_a_name_proves_nothing(host: _Host, monkeypatch: pytest.MonkeyPatch):
    def unknown(uid: int) -> pwd.struct_passwd:
        raise KeyError(f'getpwuid(): uid not found: {uid}')

    monkeypatch.setattr(pwd, 'getpwuid', unknown)

    with pytest.raises(KeyError, match='uid not found'):
        host.observe()


def test_a_tracked_edit_modifies_the_checkout(host: _Host):
    (host.checkout / 'orchestrator/src/module.py').write_text('x = 2\n')
    assert host.observe().checkout_modified is True


def _assert_unread(reading: object, *said: str) -> None:
    assert isinstance(reading, Unread)
    for text in said:
        assert text in reading.reason


def test_an_absent_worker_root_is_not_measured(host: _Host):
    (host.root / 'work').rmdir()

    facts = host.observe()

    _assert_unread(facts.worker_root, 'No such file', str(host.root / 'work'))
    _assert_unread(facts.free_disk_bytes, 'No such file')


@pytest.mark.skipif(os.geteuid() == 0, reason='root looks into any directory')
def test_a_worker_root_the_login_may_not_look_at_is_not_called_absent(host: _Host):
    closed = host.root / 'closed'
    (closed / 'work').mkdir(parents=True)
    question = host.question.model_copy(update={'worker_root': str(closed / 'work')})
    closed.chmod(0)
    try:
        facts = observe(
            question, checkout=host.checkout, environ=host.environ, probe_sandbox=lambda _: _CONFINED,
        )
    finally:
        closed.chmod(0o700)

    _assert_unread(facts.worker_root, 'Permission denied')
    _assert_unread(facts.free_disk_bytes, 'Permission denied')


@pytest.mark.parametrize('make', [Path.touch, lambda path: path.symlink_to('/')])
def test_a_worker_root_that_is_no_plain_directory_says_so(host: _Host, make: Callable[[Path], None]):
    (host.root / 'work').rmdir()
    make(host.root / 'work')
    _assert_unread(host.observe().worker_root, 'not a plain directory')


@pytest.mark.parametrize(('body', 'said'), [
    ('echo "2.1.302"; echo no node >&2; exit 3', ('exited 3', 'no node')), ('true', ('printed no version',)),
])
def test_a_cli_that_cannot_say_its_version_says_why(host: _Host, body: str, said: tuple[str, ...]):
    _executable(host.tools / 'agent-cli', body)
    _assert_unread(host.observe().cli_version, *said)


def test_a_missing_cli_is_named(host: _Host):
    missing = str(host.root / 'nothing')
    _assert_unread(read_cli_version({**host.environ, 'CLAUDE_BINARY': missing}), 'No such file', missing)


def test_a_reading_that_failed_reaches_the_other_side_with_its_reason(
    host: _Host, capsys: pytest.CaptureFixture[str],
):
    (host.root / 'work').rmdir()
    _executable(host.tools / 'agent-cli', 'exit 3')

    assert host.answer() == 0

    assert parse_answer(capsys.readouterr().out).facts() == host.observe()


def test_a_stored_login_is_reported_by_path_only(host: _Host):
    login = host.claude_home / '.credentials.json'
    login.write_text(_TOKEN)

    facts = host.observe()

    assert facts.stored_logins == (str(login),)
    assert _TOKEN not in facts.model_dump_json()


def test_unreadable_approved_files_are_no_reading(host: _Host):
    (host.claude_home / 'settings.json').symlink_to('/etc/hostname')

    approved = host.observe().approved_files

    assert approved.files is None
    assert 'settings.json' in approved.detail


@pytest.mark.parametrize(('tool', 'body', 'scope', 'linger', 'said'), [
    ('systemd-run', 'echo no user bus >&2; exit 1', False, True, 'no user bus'),
    ('loginctl', 'echo no', True, False, 'linger'),
    ('loginctl', 'echo no logind >&2; exit 1', True, False, 'no logind'),
])
def test_containment_follows_systemds_answers(
    host: _Host, tool: str, body: str, scope: bool, linger: bool, said: str,
):
    _executable(host.tools / tool, body)

    containment = host.observe().containment

    assert (containment.user_scope, containment.linger) == (scope, linger)
    assert said in containment.detail


def test_a_missing_or_plain_directory_is_no_repository(host: _Host):
    target = host.root / 'project.git'
    shutil.rmtree(target)
    assert not host.observe().repository.is_repository

    target.mkdir()
    repository = host.observe().repository
    assert not repository.is_repository
    assert repository.detail


# ---------------------------------------------------------------------------
# asking and answering
# ---------------------------------------------------------------------------


def test_the_answer_is_one_document_both_sides_read(host: _Host, capsys: pytest.CaptureFixture[str]):
    assert host.answer() == 0
    printed = capsys.readouterr().out

    json.loads(printed)
    answer = parse_answer(printed)
    assert answer.protocol == protocol_identity()
    assert answer.facts().worker == host.observe().worker


@pytest.mark.parametrize('damage', [
    lambda facts: facts.__setitem__('surprise', _TOKEN),
    lambda facts: facts.pop('sandbox'),
    lambda facts: facts.__setitem__('free_disk_bytes', _TOKEN),
])
def test_the_protocol_is_read_even_when_the_facts_cannot_be(
    host: _Host, capsys: pytest.CaptureFixture[str], damage: Callable[[dict], object],
):
    host.answer()
    document = json.loads(capsys.readouterr().out)
    damage(document['facts'])

    answer = parse_answer(json.dumps(document))

    assert answer.protocol == protocol_identity()
    with pytest.raises(AnswerUnreadable) as excinfo:
        answer.facts()
    assert _TOKEN not in str(excinfo.value)


@pytest.mark.parametrize('stdout', ['', 'Traceback', '[]', '{}', '{"protocol": {"version": 1}, "facts": {}}'])
def test_an_answer_without_a_protocol_is_unreadable(stdout: str):
    with pytest.raises(AnswerUnreadable):
        parse_answer(stdout)


@pytest.mark.parametrize('argv', [['not json'], ['{"worker_root": "/w"}'], ['{}', '{}']])
def test_a_malformed_question_is_refused(host: _Host, capsys: pytest.CaptureFixture[str], argv: list[str]):
    assert host.answer(*argv) != 0
    assert capsys.readouterr().out == ''


def test_the_question_is_asked_of_the_gates_own_isolated_python(host: _Host):
    words = shlex.split(question_command('/gate root/python', host.question))

    assert words[:4] == ['/gate root/python', '-I', '-m', 'orchestrator.agent_host_probe']
    assert [HostQuestion.model_validate_json(word) for word in words[4:]] == [host.question]


# ---------------------------------------------------------------------------
# the real sandbox
# ---------------------------------------------------------------------------


@pytest.mark.security_invariant
def test_the_kernel_confines_a_write_to_the_worker_root(tmp_path: Path):
    if skip_without_landlock():
        pytest.skip(LANDLOCK_SKIP_REASON)
    refused_parent = var_tmp_scratch_dir('df-agent-probe-')
    try:
        assert probe_sandbox(tmp_path, refused_parent) == _CONFINED
        assert list(tmp_path.iterdir()) == []
        assert list(refused_parent.iterdir()) == []
    finally:
        shutil.rmtree(refused_parent)


def test_a_kernel_without_landlock_confines_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    fake_sandbox_probes(monkeypatch, landlock_ok=False, bwrap_ok=True)

    sandbox = probe_sandbox(tmp_path, tmp_path)

    assert (sandbox.available, sandbox.confines) == (False, False)
    assert sandbox.detail
    assert list(tmp_path.iterdir()) == []


def test_a_write_that_escapes_is_not_confined(tmp_path: Path):
    """Every sandbox grants /tmp, so a refused directory under it is written to."""
    if skip_without_landlock():
        pytest.skip(LANDLOCK_SKIP_REASON)
    escaped = Path('/tmp') / f'df-agent-probe-{os.getpid()}'
    escaped.mkdir()
    try:
        sandbox = probe_sandbox(tmp_path, escaped)
        assert (sandbox.available, sandbox.confines) == (True, False)
        assert 'outside' in sandbox.detail
        assert list(escaped.iterdir()) == []
    finally:
        shutil.rmtree(escaped)
