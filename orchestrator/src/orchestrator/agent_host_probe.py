"""What an agent host is asked, and what it answers.

Two questions.  *Who are you* is :data:`LOGIN_COMMAND`, plain shell that needs
none of our code there, so it can be asked before any is delivered.  *Are you
ready* is this module, run by the pinned gate's own python on the host; the
workstation imports the same records and parsers to read the answer.

An answer reports what was measured: a reading that failed is Unread, None or
False with the reason beside it.  Nothing here prints an environment value or a
file's content, only digests, versions and paths.
"""

from __future__ import annotations

import hashlib
import json
import os
import pwd
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError
from shared.claude_executable import ClaudeLaunchSurface, claude_executable
from shared.sandbox import landlock

from orchestrator.agent_execution import ContractRecord, ProtocolIdentity, Sha256Hex
from orchestrator.agent_protocol import WorkerIdentity, protocol_identity
from orchestrator.deployed_sha import checkout_head, resolve_code_checkout, wire_path_is_dirty
from orchestrator.host_disk import volume_free_bytes
from orchestrator.roster_document import validation_text

_MACHINE_ID = Path('/etc/machine-id')
_BOOT_ID = Path('/proc/sys/kernel/random/boot_id')
_CHILD_TIMEOUT_SECS = 30
_CHILD_STDERR_CHARS = 300

# Every sandbox may write to /tmp and /dev, so only a directory outside both can show a refusal.
_REFUSED_PARENT = Path('/var/tmp')

_LOGIN = re.compile(r'(?P<machine_id>[0-9a-f]{32})\n(?P<principal>[a-z_][a-z0-9_.-]*)\n(?P<uid>[0-9]+)\n?')


class AnswerUnreadable(ValueError):
    """A host's answer is not the documented one; the message quotes nothing from it."""


# --- Who are you -------------------------------------------------------------

LOGIN_COMMAND = f'cat {_MACHINE_ID} && id -un && id -u'


@dataclass(frozen=True)
class LoginIdentity:
    machine_id: str
    principal: str
    uid: int


def parse_login(stdout: str) -> LoginIdentity:
    match = _LOGIN.fullmatch(stdout)
    if match is None:
        raise AnswerUnreadable('the login answer is not a machine id, a login name and a uid on three lines')
    return LoginIdentity(match['machine_id'], match['principal'], int(match['uid']))


# --- Approved files ----------------------------------------------------------

_APPROVED_FILES = ('CLAUDE.md', 'settings.json', 'settings.local.json')
_APPROVED_TREE = 'hooks'


class ApprovedFile(ContractRecord):
    sha256: Sha256Hex
    executable: bool


class ApprovedFilesError(ValueError):
    """A directory's hook and instruction files cannot be read as a closed set; the message names the entry."""


def read_approved_files(root: Path, *, only_approved: bool = False) -> dict[str, ApprovedFile]:
    """The hook and instruction files under *root* that shape a session, by relative path.

    That set is ``CLAUDE.md``, ``settings.json``, ``settings.local.json`` and
    everything under ``hooks/``; each must be a plain file.  Other entries of
    *root* are ignored, as a login's own state is, unless *only_approved*: the
    operator's source of the set must exist and hold nothing else.
    """
    if only_approved:
        _refuse_unapproved_entries(root)
    present = [root / name for name in _APPROVED_FILES if os.path.lexists(root / name)]
    hooks = root / _APPROVED_TREE
    if os.path.lexists(hooks):
        if hooks.is_symlink() or not hooks.is_dir():
            raise ApprovedFilesError(f'{_APPROVED_TREE} is not a plain directory')
        present.extend(_entries_below(hooks))
    try:
        return {str(path.relative_to(root)): _approved_file(path, root) for path in present}
    except OSError as exc:
        raise ApprovedFilesError(f'cannot read {exc.filename}: {exc.strerror}') from exc


def _refuse_unapproved_entries(root: Path) -> None:
    try:
        entries = {entry.name for entry in root.iterdir()}
    except OSError as exc:
        raise ApprovedFilesError(f'cannot read {root}: {exc.strerror}') from exc
    unapproved = sorted(entries - {*_APPROVED_FILES, _APPROVED_TREE})
    if unapproved:
        raise ApprovedFilesError(f'{root} holds {", ".join(unapproved)}, which is not an approved file')


def _entries_below(directory: Path) -> Iterator[Path]:
    """Everything below *directory* but its plain subdirectories, in order."""
    try:
        entries = sorted(directory.iterdir())
    except OSError as exc:
        raise ApprovedFilesError(f'cannot read {directory}: {exc.strerror}') from exc
    for entry in entries:
        if entry.is_dir() and not entry.is_symlink():
            yield from _entries_below(entry)
        else:
            yield entry


def _approved_file(path: Path, root: Path) -> ApprovedFile:
    mode = path.lstat().st_mode
    if not stat.S_ISREG(mode):
        raise ApprovedFilesError(f'{path.relative_to(root)} is not a plain file')
    with path.open('rb') as content:
        digest = hashlib.file_digest(content, 'sha256').hexdigest()
    return ApprovedFile(sha256=digest, executable=bool(mode & stat.S_IXUSR))


# --- The question and the answer ---------------------------------------------


class HostQuestion(ContractRecord):
    """What one project's grant needs measured; the paths are the host's."""

    worker_root: str
    git_target: str
    required_tools: tuple[str, ...]


class Unread(ContractRecord):
    """The reading that stands in this place failed."""

    reason: str


class DirectoryFacts(ContractRecord):
    owner: str
    mode: int
    writable: bool


class InstalledFiles(ContractRecord):
    """The login's own approved files, or None and why they could not be read."""

    files: dict[str, ApprovedFile] | None
    detail: str = ''


class SandboxFacts(ContractRecord):
    """Whether the kernel offers Landlock, and whether a sandboxed write outside its grant was refused."""

    available: bool
    confines: bool
    detail: str = ''


class ContainmentFacts(ContractRecord):
    """Whether the login can put a process in a scope of its own, and keeps its processes after logout."""

    user_scope: bool
    linger: bool
    detail: str = ''


class RepositoryFacts(ContractRecord):
    is_repository: bool
    writable: bool
    detail: str = ''


class HostFacts(ContractRecord):
    worker: WorkerIdentity
    checkout_modified: bool
    worker_root: DirectoryFacts | Unread
    free_disk_bytes: int | Unread
    cli_version: str | Unread
    approved_files: InstalledFiles
    stored_logins: tuple[str, ...]
    sandbox: SandboxFacts
    containment: ContainmentFacts
    tools: dict[str, str | None]
    repository: RepositoryFacts


@dataclass(frozen=True)
class HostAnswer:
    """An answer whose protocol is known; :meth:`facts` reads the rest, which only the same protocol explains."""

    protocol: ProtocolIdentity
    unread_facts: str

    def facts(self) -> HostFacts:
        try:
            return HostFacts.model_validate_json(self.unread_facts)
        except ValidationError as exc:
            raise AnswerUnreadable(f'the facts do not have the expected shape: {validation_text(exc)}') from exc


def parse_answer(stdout: str) -> HostAnswer:
    try:
        document = json.loads(stdout)
    except ValueError as exc:
        raise AnswerUnreadable('the answer is not one JSON document') from exc
    if not isinstance(document, dict) or set(document) != {'protocol', 'facts'}:
        raise AnswerUnreadable('the answer is not {protocol, facts}')
    try:
        protocol = ProtocolIdentity.model_validate(document['protocol'])
    except ValidationError as exc:
        raise AnswerUnreadable(f'the protocol is not readable: {validation_text(exc)}') from exc
    return HostAnswer(protocol=protocol, unread_facts=json.dumps(document['facts']))


def question_command(python: str, question: HostQuestion) -> str:
    """The remote words asking *question* of the gate whose interpreter is *python*."""
    return shlex.join([python, '-I', '-m', 'orchestrator.agent_host_probe', question.model_dump_json()])


# --- Measuring ---------------------------------------------------------------


class _ChildFailed(Exception):
    """A child process gave no usable answer; the message says how."""


def _child_output(argv: Sequence[str], environ: Mapping[str, str]) -> str:
    try:
        done = subprocess.run(
            argv, env=dict(environ), stdin=subprocess.DEVNULL, capture_output=True, text=True,
            errors='replace', timeout=_CHILD_TIMEOUT_SECS,
        )
    except subprocess.TimeoutExpired as exc:
        raise _ChildFailed(f'{argv[0]} gave no answer within {_CHILD_TIMEOUT_SECS}s') from exc
    except OSError as exc:
        raise _ChildFailed(f'cannot run {argv[0]}: {exc.strerror}') from exc
    if done.returncode != 0:
        said = done.stderr.strip()[-_CHILD_STDERR_CHARS:]
        raise _ChildFailed(f'{argv[0]} exited {done.returncode}: {said}')
    return done.stdout


def read_cli_version(environ: Mapping[str, str]) -> str | Unread:
    """The version of the claude CLI a fleet session launched from *environ* would run."""
    cli = claude_executable(ClaudeLaunchSurface.FLEET, environ)
    try:
        words = _child_output([cli, '--version'], environ).split()
    except _ChildFailed as exc:
        return Unread(reason=str(exc))
    return words[0] if words else Unread(reason=f'{cli} printed no version')


def _login_name(uid: int) -> str:
    try:
        return pwd.getpwuid(uid).pw_name
    except KeyError:
        return str(uid)


def _worker(checkout: Path) -> WorkerIdentity:
    return WorkerIdentity(
        machine_id=_MACHINE_ID.read_text().strip(), principal=_login_name(os.geteuid()),
        boot_id=_BOOT_ID.read_text().strip(), factory_sha=checkout_head(checkout),
    )


def _directory(path: Path) -> DirectoryFacts | Unread:
    try:
        found = path.lstat()
    except OSError as exc:
        return Unread(reason=f'cannot look at {path}: {exc.strerror}')
    if not stat.S_ISDIR(found.st_mode):
        return Unread(reason=f'{path} is not a plain directory')
    return DirectoryFacts(
        owner=_login_name(found.st_uid), mode=stat.S_IMODE(found.st_mode),
        writable=os.access(path, os.W_OK | os.X_OK),
    )


def _free_disk(path: Path) -> int | Unread:
    try:
        return volume_free_bytes(path)
    except OSError as exc:
        return Unread(reason=f'cannot read the free space for {path}: {exc.strerror}')


def _installed_files(claude_home: Path) -> InstalledFiles:
    try:
        return InstalledFiles(files=read_approved_files(claude_home))
    except ApprovedFilesError as exc:
        return InstalledFiles(files=None, detail=str(exc))


def _containment(environ: Mapping[str, str]) -> ContainmentFacts:
    problems = []
    user_scope = linger = True
    try:
        _child_output(['systemd-run', '--user', '--scope', '--quiet', 'true'], environ)
    except _ChildFailed as exc:
        user_scope = False
        problems.append(str(exc))
    try:
        login = _login_name(os.geteuid())
        answered = _child_output(['loginctl', 'show-user', login, '-p', 'Linger', '--value'], environ).strip()
        if answered != 'yes':
            linger = False
            problems.append(f'linger for {login} is off')
    except _ChildFailed as exc:
        linger = False
        problems.append(str(exc))
    return ContainmentFacts(user_scope=user_scope, linger=linger, detail='; '.join(problems))


def _repository(path: Path, environ: Mapping[str, str]) -> RepositoryFacts:
    try:
        # --git-dir, not -C: a plain directory inside some other repository is not one.
        _child_output(['git', '--git-dir', str(path), 'rev-parse', '--git-dir'], environ)
    except _ChildFailed as exc:
        return RepositoryFacts(is_repository=False, writable=False, detail=str(exc))
    writable = all(os.access(directory, os.W_OK | os.X_OK) for directory in (path, path / 'objects', path / 'refs'))
    return RepositoryFacts(
        is_repository=True, writable=writable, detail='' if writable else 'the login cannot write to it',
    )


def probe_sandbox(worker_root: Path, refused_parent: Path = _REFUSED_PARENT) -> SandboxFacts:
    """Have one sandboxed process write inside a grant in *worker_root* and outside it in *refused_parent*.

    Both scratch directories are writable to this login, so the second write
    fails only because the sandbox refuses it.  *refused_parent* must be
    outside /tmp and /dev, which every sandbox grants.
    """
    if not landlock.is_landlock_available():
        return SandboxFacts(available=False, confines=False, detail='the kernel does not offer Landlock')
    try:
        with (
            tempfile.TemporaryDirectory(prefix='.df-sandbox-probe-', dir=worker_root) as granted,
            tempfile.TemporaryDirectory(prefix='.df-sandbox-probe-', dir=refused_parent) as refused,
        ):
            inside, outside = Path(granted, 'written'), Path(refused, 'written')
            subprocess.run(
                landlock.build_landlock_command(
                    ['sh', '-c', 'echo x > "$1"; echo x > "$2"', 'probe', str(inside), str(outside)],
                    Path(granted), [], [granted],
                ),
                stdin=subprocess.DEVNULL, capture_output=True, timeout=_CHILD_TIMEOUT_SECS,
            )
            if not inside.exists():
                detail = 'a sandboxed process could not write inside its grant'
            elif outside.exists():
                detail = 'a sandboxed process wrote outside its grant'
            else:
                detail = ''
    except subprocess.TimeoutExpired:
        detail = f'the sandboxed process did not finish within {_CHILD_TIMEOUT_SECS}s'
    except OSError as exc:
        detail = f'cannot try the sandbox: {exc.strerror}: {exc.filename}'
    return SandboxFacts(available=True, confines=not detail, detail=detail)


def observe(
    question: HostQuestion, *, checkout: Path, environ: Mapping[str, str],
    probe_sandbox: Callable[[Path], SandboxFacts],
) -> HostFacts:
    """Measure this machine, running the factory code in *checkout*, for *question*.

    Raises when the machine cannot even say who it is or what it runs.
    """
    worker_root = Path(question.worker_root)
    claude_home = Path(environ.get('HOME') or pwd.getpwuid(os.geteuid()).pw_dir, '.claude')
    stored_login = claude_home / '.credentials.json'
    return HostFacts(
        worker=_worker(checkout),
        checkout_modified=wire_path_is_dirty(checkout),
        worker_root=_directory(worker_root),
        free_disk_bytes=_free_disk(worker_root),
        cli_version=read_cli_version(environ),
        approved_files=_installed_files(claude_home),
        stored_logins=(str(stored_login),) if os.path.lexists(stored_login) else (),
        sandbox=probe_sandbox(worker_root),
        containment=_containment(environ),
        tools={tool: shutil.which(tool, path=environ.get('PATH')) for tool in question.required_tools},
        repository=_repository(Path(question.git_target), environ),
    )


def main(
    argv: Sequence[str] | None = None, *, checkout: Path | None = None,
    environ: Mapping[str, str] = os.environ, probe_sandbox: Callable[[Path], SandboxFacts] = probe_sandbox,
) -> int:
    """Answer the one question on the command line; prints one JSON document."""
    words = sys.argv[1:] if argv is None else argv
    try:
        [asked] = words
        question = HostQuestion.model_validate_json(asked)
    except ValueError as exc:
        reason = validation_text(exc) if isinstance(exc, ValidationError) else 'expected one argument'
        print(f'agent_host_probe: not a question: {reason}', file=sys.stderr)
        return 64
    checkout = checkout or resolve_code_checkout()
    if checkout is None:
        print('agent_host_probe: no git checkout holds this code', file=sys.stderr)
        return 70
    facts = observe(question, checkout=checkout, environ=environ, probe_sandbox=probe_sandbox)
    print(json.dumps({
        'protocol': protocol_identity().model_dump(mode='json'), 'facts': facts.model_dump(mode='json'),
    }))
    return 0


if __name__ == '__main__':
    sys.exit(main())
