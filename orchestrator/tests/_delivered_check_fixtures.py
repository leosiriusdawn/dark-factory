"""Shared fixtures for ``metadata.delivered_checks``: script-kind entries and a real repository
whose branch tips add a marker file, for checks read at a commit."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

MARKER_TOKEN = 'EARLY_START_MARKER_TOKEN_V1'
MARKER_PATH = 'src/marker.py'


def install_delivered_check_script(project_root: Path, rel_path: str, body: str) -> None:
    """Write *body* to *rel_path* under *project_root* and mark it executable.

    Until this runs the script is missing, so the real runner's subprocess
    spawn raises ``FileNotFoundError`` (-> ``DeliveredCheckResult.ERRORED``);
    afterwards the next evaluation runs *body*. Deliberately NOT committed to
    git — the script kind is evaluated against the WORKING CHECKOUT, not the
    committed ``main`` tree (unlike the grep kind; see
    ``orchestrator.delivered_checks``'s module docstring).
    """
    target = project_root / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(body, encoding='utf-8')
    os.chmod(target, 0o755)


def script_check(name: str, script_rel_path: str, *, timeout_secs: float = 5) -> dict:
    """Build a script-kind ``metadata.delivered_checks`` entry — the same
    shape ``commit_planning`` stamps from a capability-manifest sidecar's
    script capability."""
    return {
        'name': name, 'kind': 'script', 'script': script_rel_path,
        'args': [], 'timeout_secs': timeout_secs,
    }


def grep_check(pattern: str, *, name: str = 'cap') -> dict:
    """A grep-kind entry expecting *pattern* present."""
    return {'name': name, 'kind': 'grep', 'pattern': pattern, 'expect': 'present'}


def _git_env() -> dict[str, str]:
    return {
        **os.environ,
        'GIT_CONFIG_GLOBAL': os.devnull,
        'GIT_CONFIG_NOSYSTEM': '1',
        'GIT_AUTHOR_NAME': 'Test',
        'GIT_AUTHOR_EMAIL': 'test@example.com',
        'GIT_COMMITTER_NAME': 'Test',
        'GIT_COMMITTER_EMAIL': 'test@example.com',
    }


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(root), *args],
        check=True, capture_output=True, text=True, env=_git_env(),
    ).stdout.strip()


class MarkerRepo:
    """A real repository: ``main`` plus *branch*, whose tip adds :data:`MARKER_PATH` carrying
    :data:`MARKER_TOKEN`.  ``main`` stays checked out."""

    def __init__(self, root: Path, branch: str = 'task/P') -> None:
        subprocess.run(
            ['git', 'init', '-b', 'main', str(root)],
            check=True, capture_output=True, text=True, env=_git_env(),
        )
        (root / 'README.md').write_text('# fixture\n', encoding='utf-8')
        _git(root, 'add', 'README.md')
        _git(root, 'commit', '-m', 'initial')
        self.root = root
        self.main_sha = _git(root, 'rev-parse', 'HEAD')
        self.tip_sha = self.add_branch(branch)

    def add_branch(self, branch: str, *, text: str = f'{MARKER_TOKEN}\n') -> str:
        """Branch *branch* off ``main`` with one commit writing *text* to the marker; return its tip."""
        _git(self.root, 'branch', branch, self.main_sha)
        return self.commit_on(branch, MARKER_PATH, text)

    def commit_on(self, branch: str, rel_path: str, text: str) -> str:
        """Commit *text* at *rel_path* on top of *branch*; return the new tip."""
        _git(self.root, 'checkout', '--quiet', branch)
        try:
            target = self.root / rel_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding='utf-8')
            _git(self.root, 'add', rel_path)
            _git(self.root, 'commit', '-m', f'write {rel_path}')
            return _git(self.root, 'rev-parse', 'HEAD')
        finally:
            _git(self.root, 'checkout', '--quiet', 'main')

    def move_on(self, branch: str, src: str, dst: str, *, text: str | None = None) -> str:
        """Commit ``git mv src dst`` on top of *branch* (rewriting *dst* with *text* when given);
        return the new tip."""
        _git(self.root, 'checkout', '--quiet', branch)
        try:
            target = self.root / dst
            target.parent.mkdir(parents=True, exist_ok=True)
            _git(self.root, 'mv', src, dst)
            if text is not None:
                target.write_text(text, encoding='utf-8')
                _git(self.root, 'add', dst)
            _git(self.root, 'commit', '-m', f'move {src} to {dst}')
            return _git(self.root, 'rev-parse', 'HEAD')
        finally:
            _git(self.root, 'checkout', '--quiet', 'main')

    def remove_on(self, branch: str, rel_path: str) -> str:
        """Commit ``git rm rel_path`` on top of *branch*; return the new tip."""
        _git(self.root, 'checkout', '--quiet', branch)
        try:
            _git(self.root, 'rm', '--quiet', rel_path)
            _git(self.root, 'commit', '-m', f'remove {rel_path}')
            return _git(self.root, 'rev-parse', 'HEAD')
        finally:
            _git(self.root, 'checkout', '--quiet', 'main')
