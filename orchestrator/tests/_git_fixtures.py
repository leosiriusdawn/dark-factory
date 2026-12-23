"""Pristine committed git repos and scenes for tests, copied rather than rebuilt.

A :class:`RepoSeed` (one initial commit) is built once per process into a
template; a :class:`GitScene` (any committed state: branches, linked
worktrees, custom refs, typed facts) is built once per RUN, published into a
directory every xdist worker shares, and copied with its recorded absolute
paths rewritten to the copy.  A worker never waits on another's build in
flight: it builds its own private instance straight into the destination.
Every copy is refreshed with
``git update-index --refresh`` once per checkout: a copied index is stat-dirty
to plumbing (inode and ctime differ) until it is, and porcelain hides that by
refreshing silently.  The session instance is installed by
``orchestrator/tests/conftest.py::pristine_repo_templates``.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import fcntl
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import typing
import uuid
from collections.abc import Awaitable, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env

if TYPE_CHECKING:
    from _typeshed import DataclassInstance


def _plain_text_of(path: Path) -> str:
    """*path*'s UTF-8 text, refusing by path anything a text seed would silently alter."""
    if path.is_symlink() or not path.is_file():
        raise ValueError(f'a tree seed carries regular files only: {path}')
    if path.stat().st_mode & 0o111:
        raise ValueError(f'a tree seed carries no file modes, so cannot keep {path} executable')
    try:
        return path.read_bytes().decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ValueError(f'a tree seed carries UTF-8 text only: {path}') from exc


@dataclass(frozen=True)
class RepoSeed:
    """The initial commit's contents: ``(relative path, text)`` pairs plus a message."""

    files: tuple[tuple[str, str], ...]
    message: str

    def __post_init__(self) -> None:
        if not self.files:
            raise ValueError('a RepoSeed must commit at least one file')
        for relpath, _text in self.files:
            path = PurePosixPath(relpath)
            if not path.parts or path.is_absolute() or '..' in path.parts:
                raise ValueError(f'seed path must stay inside the repo: {relpath!r}')

    @classmethod
    def from_tree(cls, root: Path, message: str) -> RepoSeed:
        """Seed every file under *root*; one a text seed cannot carry raises, naming it."""
        if not root.is_dir():
            raise ValueError(f'a tree seed needs a directory: {root}')
        return cls(
            files=tuple(
                (path.relative_to(root).as_posix(), _plain_text_of(path))
                for path in sorted(root.rglob('*'))
                if path.is_symlink() or not path.is_dir()
            ),
            message=message,
        )


README_SEED = RepoSeed(files=(('README.md', '# Test\n'),), message='Initial commit')
LIB_VARIABLE_SEED = RepoSeed(files=(('lib.py', 'x = 1\n'),), message='Initial')
LIB_FUNCTION_SEED = RepoSeed(
    files=(('lib.py', 'def greet(name): return name\n'),), message='Initial commit',
)


def _git_env(cwd: Path) -> dict[str, str]:
    env = git_env_with_ceiling(cwd)
    for key in git_redirect_env(env):
        del env[key]
    return env


def _git(cwd: Path, *args: str) -> None:
    try:
        subprocess.run(
            ['git', *args], cwd=cwd, env=_git_env(cwd),
            check=True, capture_output=True, text=True,
        )
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(
            f'git {" ".join(args)} failed in {cwd}: {exc.stderr.strip()}'
        ) from exc


def build_repo(dest: Path, seed: RepoSeed) -> Path:
    """The one reference recipe.  Files already in *dest* join the initial commit."""
    dest.mkdir(parents=True, exist_ok=True)
    _git(dest, 'init', '-b', 'main')
    _git(dest, 'config', 'user.email', 'test@test.com')
    _git(dest, 'config', 'user.name', 'Test')
    for relpath, text in seed.files:
        target = dest / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
    _git(dest, 'add', '-A')
    _git(dest, 'commit', '-m', seed.message)
    return dest


def _refuse_non_empty(what: str, dest: Path) -> None:
    if dest.exists() and any(dest.iterdir()):
        raise ValueError(
            f'refusing to copy {what} into non-empty {dest}: the copy would merge into it'
        )


def copy_repo(source: Path, dest: Path) -> Path:
    """Copy committed repo *source*, untracked files included, into an absent or empty *dest*, refreshing the index so plumbing sees the copy clean; one git spawn."""
    _refuse_non_empty(str(source), dest)
    shutil.copytree(source, dest, symlinks=True, dirs_exist_ok=True)
    _git(dest, 'update-index', '--refresh')
    return dest


F = TypeVar('F', bound='DataclassInstance')

_SCENE_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]*')
_scene_registry: dict[str, GitScene[Any]] = {}
_scene_registry_lock = threading.Lock()


@dataclass(frozen=True)
class GitScene(Generic[F]):
    """A committed git state *build* makes over an empty root, returning its *facts*.

    *facts* is a frozen dataclass of JSON values; paths in it are relative to
    the scene root.  *name* is unique per process: a second, different spec
    under one name is refused.
    """

    name: str
    build: Callable[[Path], Awaitable[F]]
    facts: type[F]

    def __post_init__(self) -> None:
        if not _SCENE_NAME.fullmatch(self.name):
            raise ValueError(f'a scene name must be one safe path component: {self.name!r}')
        with _scene_registry_lock:
            known = _scene_registry.setdefault(self.name, self)
        if known != self:
            raise ValueError(
                f'scene name {self.name!r} already names {known!r}; refusing {self!r}'
            )


@dataclass(frozen=True)
class SceneCopy(Generic[F]):
    """A private copy of a scene at *root*, with the facts its build returned."""

    root: Path
    facts: F


@dataclass(frozen=True)
class _PublishedScene:
    root: Path
    build_root: str
    build_root_resolved: str
    relocate: tuple[str, ...]
    checkouts: tuple[str, ...]
    facts: dict[str, Any]

    @classmethod
    def read(cls, home: Path) -> _PublishedScene:
        record = json.loads((home / 'scene.json').read_text(encoding='utf-8'))
        return cls(
            root=home / 'root',
            build_root=record['build_root'],
            build_root_resolved=record['build_root_resolved'],
            relocate=tuple(record['relocate']),
            checkouts=tuple(record['checkouts']),
            facts=record['facts'],
        )


def scene_copy_git_spawns(linked_worktrees: int) -> int:
    """The git processes one copy of a published scene spawns: an index refresh per checkout."""
    return 1 + linked_worktrees


_building = threading.local()


async def _awaited(awaitable: Awaitable[F]) -> F:
    return await awaitable


def _run_builder(scene: GitScene[F], root: Path) -> F:
    """Run *scene*'s async builder in its own thread, so sync and in-loop callers both work."""
    def build() -> F:
        _building.name = scene.name
        try:
            return asyncio.run(_awaited(scene.build(root)))
        finally:
            _building.name = None

    with ThreadPoolExecutor(max_workers=1, thread_name_prefix='git-scene') as pool:
        try:
            facts = pool.submit(build).result()
        except Exception as exc:
            raise RuntimeError(f'scene {scene.name!r} failed to build in {root}') from exc
    if not isinstance(facts, scene.facts):
        raise TypeError(f'scene {scene.name!r} built {facts!r}, not a {scene.facts.__name__}')
    return facts


@contextlib.contextmanager
def _exclusive_unless_held(lock_path: Path) -> Iterator[bool]:
    """Hold *lock_path* exclusively and yield True, or yield False at once if another holds it."""
    with lock_path.open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _is_git_dir(directory: Path) -> bool:
    return (directory / 'HEAD').is_file() and (directory / 'objects').is_dir()


def _walk(root: Path) -> Iterator[tuple[Path, list[str], list[str]]]:
    """Every directory under *root* except object stores, which a scene keeps free of paths.

    The one object-store file that can hold a path, ``objects/info/alternates``, is refused
    by ``_relocatable_files`` before the store is skipped.
    """
    for dirpath, dirnames, filenames in os.walk(root):
        directory = Path(dirpath)
        if _is_git_dir(directory):
            dirnames.remove('objects')
        yield directory, dirnames, filenames


def _scene_checkouts(root: Path) -> tuple[str, ...]:
    return tuple(sorted(
        directory.relative_to(root).as_posix()
        for directory, dirnames, filenames in _walk(root)
        if '.git' in dirnames or '.git' in filenames
    ))


def _tracked_files(root: Path, checkouts: tuple[str, ...]) -> set[str]:
    tracked: set[str] = set()
    for checkout in checkouts:
        listing = subprocess.run(
            ['git', 'ls-files', '-z'], cwd=root / checkout, env=_git_env(root / checkout),
            check=True, capture_output=True, text=True,
        ).stdout
        tracked.update(
            (PurePosixPath(checkout) / relpath).as_posix()
            for relpath in listing.split('\0') if relpath
        )
    return tracked


def _relocatable_files(name: str, root: Path, spellings: tuple[str, ...]) -> tuple[str, ...]:
    """The files under *root* holding a build-root spelling; refuses any a copy cannot rewrite."""
    needles = tuple(spelling.encode() for spelling in spellings)
    holding: list[str] = []
    for directory, dirnames, filenames in _walk(root):
        alternates = directory / 'objects' / 'info' / 'alternates'
        if _is_git_dir(directory) and alternates.exists():
            raise ValueError(
                f'scene {name!r}: {alternates.relative_to(root).as_posix()} borrows another '
                'object store; a scene owns all of its objects'
            )
        for entry in (*dirnames, *filenames):
            path = directory / entry
            relpath = path.relative_to(root).as_posix()
            if path.is_symlink():
                target = os.readlink(path)
                if os.path.isabs(target) and any(target.startswith(s) for s in spellings):
                    raise ValueError(
                        f'scene {name!r}: symlink {relpath} points into the build root: {target}'
                    )
            elif entry in filenames:
                data = path.read_bytes()
                if any(needle in data for needle in needles):
                    try:
                        data.decode('utf-8')
                    except UnicodeDecodeError as exc:
                        raise ValueError(
                            f'scene {name!r}: non-UTF-8 file {relpath} holds the build root'
                        ) from exc
                    holding.append(relpath)
    return tuple(sorted(holding))


def _validated_record(
    scene: GitScene[F], root: Path, facts: F,
) -> dict[str, Any]:
    """What a copy needs to relocate *root*; refuses a scene a copy cannot reproduce faithfully."""
    spellings = tuple(dict.fromkeys((str(root), str(root.resolve()))))
    checkouts = _scene_checkouts(root)
    for checkout in checkouts:
        try:
            _git(root / checkout, 'update-index', '--refresh')
        except RuntimeError as exc:
            raise ValueError(
                f'scene {scene.name!r}: checkout {checkout} is not a committed state; '
                'dirty state belongs in the test body'
            ) from exc
    relocate = _relocatable_files(scene.name, root, spellings)
    if any('.git' not in PurePosixPath(relpath).parts for relpath in relocate):
        leaked = sorted(set(relocate) & _tracked_files(root, checkouts))
        if leaked:
            raise ValueError(
                f'scene {scene.name!r}: tracked files hold the build root: {leaked}'
            )
    facts_json = dataclasses.asdict(facts)
    leaked_facts = sorted(
        field for field, value in facts_json.items()
        if any(spelling in json.dumps(value) for spelling in spellings)
    )
    if leaked_facts:
        raise ValueError(
            f'scene {scene.name!r}: facts hold the build root: {leaked_facts}'
        )
    return {
        'build_root': spellings[0],
        'build_root_resolved': spellings[-1],
        'relocate': list(relocate),
        'checkouts': list(checkouts),
        'facts': facts_json,
    }


def _facts_from_json(facts_type: type[F], data: dict[str, Any]) -> F:
    hints = typing.get_type_hints(facts_type)
    return facts_type(**{
        field: tuple(value)
        if isinstance(value, list) and typing.get_origin(hints.get(field)) is tuple
        else value
        for field, value in data.items()
    })


def _copy_published(
    published: _PublishedScene, dest: Path, facts_type: type[F],
) -> SceneCopy[F]:
    dest = dest.absolute()
    shutil.copytree(published.root, dest, symlinks=True, dirs_exist_ok=True)
    replacements = sorted(
        {
            published.build_root: str(dest),
            published.build_root_resolved: str(dest.resolve()),
        }.items(),
        key=lambda pair: len(pair[0]), reverse=True,
    )
    for relpath in published.relocate:
        path = dest / relpath
        text = path.read_bytes().decode('utf-8')
        for old, new in replacements:
            text = text.replace(old, new)
        path.write_bytes(text.encode('utf-8'))
    for checkout in published.checkouts:
        _git(dest / checkout, 'update-index', '--refresh')
    return SceneCopy(root=dest, facts=_facts_from_json(facts_type, published.facts))


def _build_privately(scene: GitScene[F], dest: Path) -> SceneCopy[F]:
    """Build *scene* in *dest* itself, held to the same refusals a published build is."""
    root = dest.absolute()
    root.mkdir(parents=True, exist_ok=True)
    record = _validated_record(scene, root, _run_builder(scene, root))
    return SceneCopy(root=root, facts=_facts_from_json(scene.facts, record['facts']))


class RepoTemplates:
    """Seed templates under *root*, built on first use by this process.

    Scene templates are published under *scene_root*, which every process of
    one run may share, and built under this process's own *build_root*.
    """

    def __init__(
        self, root: Path, scene_root: Path | None = None, build_root: Path | None = None,
    ) -> None:
        self._root = root
        self._scene_root = scene_root if scene_root is not None else root / 'scenes'
        self._build_root = build_root if build_root is not None else root / 'scene-builds'
        self._templates: dict[RepoSeed, Path] = {}
        self._scenes: dict[str, _PublishedScene] = {}

    @property
    def root(self) -> Path:
        return self._root

    @property
    def scene_root(self) -> Path:
        return self._scene_root

    @property
    def build_root(self) -> Path:
        return self._build_root

    def scene(self, dest: Path, scene: GitScene[F]) -> SceneCopy[F]:
        """Make an absent or empty *dest* a private copy of *scene*, building it once per run."""
        _refuse_non_empty(f'scene {scene.name!r}', dest)
        building = getattr(_building, 'name', None)
        if building is not None:
            raise RuntimeError(
                f'scene {scene.name!r} requested while building scene {building!r}'
            )
        published = self._scenes.get(scene.name) or self._published(scene)
        if published is None:
            return _build_privately(scene, dest)
        self._scenes[scene.name] = published
        return _copy_published(published, dest, scene.facts)

    def _published(self, scene: GitScene[F]) -> _PublishedScene | None:
        """The run's published *scene*, publishing it here first; None while another process builds it."""
        home = self._scene_root / scene.name
        if not home.exists():
            self._scene_root.mkdir(parents=True, exist_ok=True)
            with _exclusive_unless_held(self._scene_root / f'{scene.name}.lock') as held:
                if not home.exists():
                    if not held:
                        return None
                    self._publish(scene, home)
        return _PublishedScene.read(home)

    def _publish(self, scene: GitScene[F], home: Path) -> None:
        build_dir = self._build_root / f'{scene.name}-{uuid.uuid4().hex}'
        root = build_dir / 'root'
        root.mkdir(parents=True)
        record = _validated_record(scene, root, _run_builder(scene, root))
        (build_dir / 'scene.json').write_text(json.dumps(record), encoding='utf-8')
        try:
            os.rename(build_dir, home)
        except OSError:
            if not home.exists():
                raise
            shutil.rmtree(build_dir)

    def seed(self, dest: Path, seed: RepoSeed = README_SEED) -> Path:
        """Make *dest* a pristine repo for *seed*.

        An absent or empty *dest* gets a copy of the template: one git spawn.
        A non-empty *dest* cannot be copied into without leaving its files
        untracked, so it pays for a full :func:`build_repo` in place instead,
        and its files land in the initial commit exactly as ``git add -A``
        would have put them there.
        """
        if dest.exists() and any(dest.iterdir()):
            return build_repo(dest, seed)
        return self._copy_template(dest, seed)

    def _copy_template(self, dest: Path, seed: RepoSeed) -> Path:
        return copy_repo(self._template(seed), dest)

    def _template(self, seed: RepoSeed) -> Path:
        if seed not in self._templates:
            self._root.mkdir(parents=True, exist_ok=True)
            scratch = Path(tempfile.mkdtemp(dir=self._root, prefix='seed-'))
            self._templates[seed] = build_repo(scratch / 'repo', seed)
        return self._templates[seed]


#: The most git processes one seed spawns: a cold template build plus the copy's index refresh, measured by test_git_fixtures.py::test_seed_repo_max_git_spawns_is_the_costliest_seed_path.
SEED_REPO_MAX_GIT_SPAWNS = 6

_session: RepoTemplates | None = None


@contextlib.contextmanager
def session_templates(
    root: Path, scene_root: Path | None = None, build_root: Path | None = None,
) -> Iterator[RepoTemplates]:
    """Install a process-wide :class:`RepoTemplates`; restore the previous on exit."""
    global _session
    previous = _session
    templates = RepoTemplates(root, scene_root=scene_root, build_root=build_root)
    _session = templates
    try:
        yield templates
    finally:
        _session = previous


def seed_repo(dest: Path, seed: RepoSeed = README_SEED) -> Path:
    """Make *dest* a pristine repo for *seed* via the session's :meth:`RepoTemplates.seed`.

    Seed an absent or empty *dest*: a non-empty one forfeits the copy and pays
    for a full build.
    """
    return _session_templates().seed(dest, seed)


def copy_scene(dest: Path, scene: GitScene[F]) -> SceneCopy[F]:
    """Make an absent or empty *dest* a private copy of *scene* via the session's :meth:`RepoTemplates.scene`."""
    return _session_templates().scene(dest, scene)


def _session_templates() -> RepoTemplates:
    if _session is None:
        raise RuntimeError(
            'no session RepoTemplates is installed; '
            'orchestrator/tests/conftest.py::pristine_repo_templates installs one'
        )
    return _session
