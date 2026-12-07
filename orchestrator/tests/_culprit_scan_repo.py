"""Real git repos holding a real pytest module, for the culprit-scan engine tests.

A repo built by :func:`init_scan_repo` has module ``pkg`` (and optionally a
module ``lib`` with the same relative test path) whose probe tests read the
tree they run in:

- ``test_t``, ``test_u``, ``test_a`` fail iff ``bad_t.txt`` (``bad_u.txt``,
  ``bad_a.txt``) is at the tree's root, so a member that adds the file is
  that test's culprit;
- ``test_flaky`` fails on the first run in a fresh tree and passes on the
  second, through a marker it writes beside itself;
- ``test_hang`` sleeps far longer than any test's budget;
- ``test_ok`` passes.

With a ``session_log`` each module's conftest appends one line per pytest
session to that absolute path, outside every tree:
``<tree dir name> start <ns>``, ``<tree dir name> files <a.txt,b.txt>`` (the
tree's root-level ``*.txt`` names) and ``<tree dir name> end <ns>``, with
``time.monotonic_ns()``, which every process on the host shares.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import yaml
from _git_fixtures import RepoSeed, build_repo
from _orch_helpers import env_resolving_running_interpreter, git_env_with_ceiling
from df_pytest_isolation import git_redirect_env

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps

__all__ = [
    'Batch',
    'ScanRepo',
    'Session',
    'files_seen',
    'init_scan_repo',
    'make_config',
    'module_configs',
    'probe_id',
    'scan_worktrees',
    'sessions',
    'write_project_config',
]

SCAN_BAND = '_culpritscan-'
PROBE_FILE = 'tests/test_probe.py'

_PROBE = '''\
import time
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_TREE = _HERE.parents[1]
SLEEP_SECS = {sleep_secs!r}


def _clean(name):
    time.sleep(SLEEP_SECS)
    assert not (_TREE / f'bad_{{name}}.txt').exists(), f'bad_{{name}}.txt is in this tree'


def test_t():
    _clean('t')


def test_u():
    _clean('u')


def test_a():
    _clean('a')


def test_ok():
    pass


def test_flaky():
    marker = _HERE / '.flaky-ran'
    if marker.exists():
        return
    marker.write_text('ran', encoding='utf-8')
    raise AssertionError('the first run of the flaky probe in this tree fails')


def test_hang():
    time.sleep(3600)
'''

_SESSION_CONFTEST = '''\
import time
from pathlib import Path

_LOG = {log!r}
_TREE = Path(__file__).resolve().parents[1]


def _log(event):
    with open(_LOG, 'a', encoding='utf-8') as log:
        log.write(f'{{_TREE.name}} {{event}}\\n')


def pytest_sessionstart(session):
    _log(f'start {{time.monotonic_ns()}}')
    _log('files ' + ','.join(sorted(p.name for p in _TREE.glob('*.txt'))))


def pytest_sessionfinish(session, exitstatus):
    _log(f'end {{time.monotonic_ns()}}')
'''


def probe_id(name: str, module: str | None = 'pkg') -> str:
    """The node id of probe test ``test_<name>``, root-qualified by *module* (None: module-relative)."""
    relative = f'{PROBE_FILE}::test_{name}'
    return relative if module is None else f'{module}/{relative}'


def _module_files(module: str, sleep_secs: float, session_log: Path | None) -> dict[str, str]:
    files = {
        f'{module}/pytest.ini': '[pytest]\n',
        f'{module}/{PROBE_FILE}': _PROBE.format(sleep_secs=sleep_secs),
    }
    if session_log is not None:
        files[f'{module}/conftest.py'] = _SESSION_CONFTEST.format(log=str(session_log))
    return files


def _git_env(cwd: Path) -> dict[str, str]:
    env = git_env_with_ceiling(cwd)
    for key in git_redirect_env(env):
        del env[key]
    return env


@dataclass(frozen=True)
class Batch:
    """A batch built by :meth:`ScanRepo.build_batch`: each member's merge commit and the tip."""

    base: str
    member_tips: tuple[str, ...]
    merge_commits: tuple[str, ...]

    @property
    def tip(self) -> str:
        return self.merge_commits[-1]


@dataclass(frozen=True)
class ScanRepo:
    """A real repo on ``main``; every helper returns plain shas."""

    path: Path

    def git(self, *args: str) -> str:
        completed = subprocess.run(
            ['git', *args], cwd=self.path, env=_git_env(self.path),
            capture_output=True, text=True, check=False,
        )
        if completed.returncode != 0:
            raise RuntimeError(
                f'git {" ".join(args)} failed in {self.path}: {completed.stderr.strip()}'
            )
        return completed.stdout.strip()

    def _commit(self, files: Mapping[str, str | None], message: str) -> str:
        for relpath, text in files.items():
            target = self.path / relpath
            if text is None:
                target.unlink()
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding='utf-8')
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', message)
        return self.git('rev-parse', 'HEAD')

    def commit_root(self, files: Mapping[str, str | None]) -> str:
        """Commit *files* onto ``main`` (None deletes a file) and return the new root sha."""
        self.git('checkout', '-q', 'main')
        return self._commit(files, 'root')

    def member_branch(self, name: str, base: str, files: Mapping[str, str | None]) -> str:
        """Branch *name* off *base*, commit *files* on it, and return its tip."""
        self.git('checkout', '-q', '-B', name, base)
        try:
            return self._commit(files, f'member {name}')
        finally:
            self.git('checkout', '-q', 'main')

    def build_batch(
        self, base: str, member_tips: Sequence[str], *, take_theirs: bool = False,
    ) -> Batch:
        """Merge each tip ``--no-ff`` onto *base* in land order, as ``worker.py::build_chain`` does.

        *take_theirs* resolves a conflicting hunk with the member's side, for a
        batch whose member does not merge onto the root alone.
        """
        self.git('checkout', '-q', '--detach', base)
        strategy = ('-X', 'theirs') if take_theirs else ()
        merges: list[str] = []
        try:
            for position, tip in enumerate(member_tips, start=1):
                self.git('merge', '-q', '--no-ff', *strategy, '-m', f'Merge member {position}', tip)
                merges.append(self.git('rev-parse', 'HEAD'))
        finally:
            self.git('checkout', '-q', 'main')
        return Batch(base=base, member_tips=tuple(member_tips), merge_commits=tuple(merges))


def init_scan_repo(
    dest: Path,
    *,
    lib: bool = False,
    session_log: Path | None = None,
    sleep_secs: float = 0.0,
) -> ScanRepo:
    """A repo at *dest* whose first commit on ``main`` holds module ``pkg`` (and ``lib``)."""
    files: dict[str, str] = {'README.md': '# scan\n'}
    for module in ('pkg', 'lib') if lib else ('pkg',):
        files.update(_module_files(module, sleep_secs, session_log))
    build_repo(dest, RepoSeed(files=tuple(sorted(files.items())), message='Initial commit'))
    return ScanRepo(dest)


def module_configs(*, lib: bool = False) -> dict[str, ModuleConfig]:
    """The repo's modules, as ``OrchestratorConfig.module_configs_or_empty`` gives them."""
    return {
        prefix: ModuleConfig(
            prefix=prefix, test_command='pytest', lint_command=None, type_check_command=None,
        )
        for prefix in (('pkg', 'lib') if lib else ('pkg',))
    }


def make_config(repo: Path, *, preprovision_command: str = '') -> OrchestratorConfig:
    """As ``test_run_node_ids.py::_make_config``: a bare ``pytest`` resolves; nothing is provisioned by default."""
    return OrchestratorConfig(
        project_root=repo,
        max_concurrent_tasks=1,
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
        ),
        merge_verify_breadth='full',
        verify_admission_enabled=False,
        verify_cold_preprovision_command=preprovision_command,
        verify_env={'PATH': env_resolving_running_interpreter(os.environ)['PATH']},
    )


def write_project_config(root: Path, *, lib: bool = False) -> Path:
    """``<root>/dark-factory-orchestrator.yaml`` and each module's ``orchestrator.yaml``, as :func:`make_config` builds it.

    Written into the checkout, untracked, so ``load_config`` discovers the
    modules; write it after the last commit, since a commit adds every file.
    """
    for prefix in ('pkg', 'lib') if lib else ('pkg',):
        (root / prefix).mkdir(parents=True, exist_ok=True)
        (root / prefix / 'orchestrator.yaml').write_text(yaml.safe_dump({'test_command': 'pytest'}), encoding='utf-8')
    path = root / 'dark-factory-orchestrator.yaml'
    path.write_text(yaml.safe_dump({
        'project_root': str(root),
        'git': {'main_branch': 'main', 'branch_prefix': 'task/', 'remote': 'origin', 'worktree_dir': '.worktrees'},
        'merge_verify_breadth': 'full',
        'verify_admission_enabled': False,
        'verify_cold_preprovision_command': '',
        'verify_env': {'PATH': env_resolving_running_interpreter(os.environ)['PATH']},
        'escalate_preexisting_main_break': False,
    }), encoding='utf-8')
    return path


def scan_worktrees(git_ops: GitOps) -> tuple[str, ...]:
    """Every trace of a scan tree: ``_culpritscan-*`` entries under worktree_base and git registrations."""
    base = git_ops.worktree_base
    entries = sorted(p.name for p in base.glob(f'{SCAN_BAND}*')) if base.is_dir() else []
    porcelain = subprocess.run(
        ['git', 'worktree', 'list', '--porcelain'],
        cwd=git_ops.project_root, env=_git_env(git_ops.project_root),
        capture_output=True, text=True, check=True,
    ).stdout
    registered = sorted(
        line.removeprefix('worktree ')
        for line in porcelain.splitlines()
        if line.startswith('worktree ') and Path(line.removeprefix('worktree ')).name.startswith(SCAN_BAND)
    )
    return (*entries, *registered)


@dataclass(frozen=True)
class Session:
    """One pytest session in one scan tree, read back from a session log."""

    tree: str
    start_ns: int
    end_ns: int
    files: tuple[str, ...]

    def overlaps(self, other: Session) -> bool:
        return self.start_ns < other.end_ns and other.start_ns < self.end_ns


def files_seen(log: Path) -> tuple[tuple[str, ...], ...]:
    """Each started session's root-level ``*.txt`` names, in log order, ended or not."""
    if not log.exists():
        return ()
    return tuple(
        tuple(name for name in value.split(',') if name)
        for _tree, event, value in (
            (*line.split(' ', 2), '', '')[:3] for line in log.read_text(encoding='utf-8').splitlines()
        )
        if event == 'files'
    )


def sessions(log: Path) -> tuple[Session, ...]:
    """The log's sessions in start order; a tree's sessions are serial, so lines pair in order."""
    open_by_tree: dict[str, tuple[int, tuple[str, ...]]] = {}
    done: list[Session] = []
    for line in log.read_text(encoding='utf-8').splitlines():
        tree, event, value = (*line.split(' ', 2), '', '')[:3]
        if event == 'start':
            open_by_tree[tree] = (int(value), ())
        elif event == 'files':
            start, _files = open_by_tree[tree]
            open_by_tree[tree] = (start, tuple(name for name in value.split(',') if name))
        elif event == 'end':
            start, files = open_by_tree.pop(tree)
            done.append(Session(tree=tree, start_ns=start, end_ns=int(value), files=files))
    return tuple(sorted(done, key=lambda s: s.start_ns))
