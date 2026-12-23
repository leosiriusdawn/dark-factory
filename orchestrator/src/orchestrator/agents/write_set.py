"""Single-source writable-path derivation for sandboxed agent invocations.

``compute_write_set()`` is the SINGLE source of truth (PRD D11 / INV-5
no-lockstep-duplication) for the writable-path list that BOTH sandbox
backends consume via their existing ``writable_modules``/``writable_extras``
params (bwrap ``build_bwrap_command``, landlock ``build_landlock_command``,
dispatcher ``wrap_command``). This module is derivation-only — no backend or
call-site is wired up here (that's alpha3/alpha4).

Contract (PRD Sec Contract) — derived per-invocation from the worktree path:
  1. whole worktree root (D1)
  2. ``<base>/.task-meta/<name>/`` (via ``TaskArtifacts.meta_root_for``)
  2b. the dispatch's task root, by default ``<base>/.task-meta/task-<id>/``
      (via ``TaskArtifacts.task_root_for``)
  3-6. main ``.git`` carve-outs (``objects/``, ``refs/heads/task/``,
       ``logs/refs/heads/task/``, ``worktrees/<name>/``) derived by parsing
       ``<worktree>/.git``'s ``gitdir:`` line
  7. ``~/.cache/uv/``
  8. ``~/.cache/tree-sitter/`` (task 3382) — the tree-sitter grammar-cache
     SUBDIR specifically, never the ``~/.cache`` parent, which would hand
     every sandboxed role write access to every other tool cache there
  9. ``~/.claude/fleet/`` (alpha1 FINAL-WRITABLE-LIST — see
     ``plans/os-sandbox-claude-home-writer-audit.md``)
  9b. the markup-guard journal dir (task 12150) under the worktree's store
      root (``shared/src/shared/project_layout.py::worktree_store_root``),
      where the plan-tools and verdict-tools markup fact journal lands. The
      store root is the main checkout for a task worktree and the eval
      worktree root for an eval cell (task 15046). It is the only grant under
      either root's ``data/``; ``data/escalations`` is not granted
      (``plans/toolcall-markup-containment-prd.md`` D14)
  9c. conditional, codex backend only: enumerated codex-home subpaths
      (``CodexHomeGrants``), never the codex home itself — see
      ``plans/os-sandbox-codex-home-writer-audit.md``. Codex's sqlite state
      goes into row 1 instead, via ``codex_sandbox_env.py::codex_sandbox_env``
  10-11. ``/tmp/``, ``/dev/``
  12-13. conditional: ``<project_root>/.git/`` plus the narrowest grant per
         declared docs path (a directory grant only inside a top-level docs
         dir), present only when
         ``docs_scope.docs_only_paths(declared_files)`` is non-empty
         (``plans/os-sandbox-worktree-containment-prd.md`` §Docs-only main grant)

Everything else is read-only. A sandboxed role's tool caches are redirected
into these rows by ``sandbox_tool_env``, never granted a new row
(``docs/sandbox-fleet-status.md`` §Tool caches). The common dir's ``rr-cache`` is deliberately
not granted; sandboxed agents run with rerere off instead
(``orchestrator/src/orchestrator/agents/sandbox_git_config.py``).
``compute_write_set`` is a PURE derivation —
no filesystem side effects (no makedirs). The backends skip a nonexistent
writable path, so the carve-outs that must pre-exist are created outside the
sandbox by ``ensure_sandbox_dirs``. ``WriteSet.is_foreign_task_meta`` is the
query plan-tools uses to flag a plan step naming another task's
``.task-meta`` (task 4825).
"""
from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from shared.backends import Backend
from shared.project_layout import markup_guard_journal_dir, worktree_store_root

from orchestrator.agents.codex_login import chatgpt_login_present, codex_home
from orchestrator.agents.docs_scope import docs_only_paths, is_in_docs_tree
from orchestrator.artifacts import TaskArtifacts

logger = logging.getLogger(__name__)


_CODEX_AUDIT_DOC = 'plans/os-sandbox-codex-home-writer-audit.md'


def _strictly_inside(path: Path, root: Path) -> bool:
    """Whether *path* lies beneath *root* and is not *root* itself: the one containment predicate here."""
    return path != root and path.is_relative_to(root)


@dataclass(frozen=True)
class CodexAuthGrant:
    """The credential dir auth.json resolves into, and the root's auth.lock (§Auth layout)."""

    credential_dir: Path
    lock: Path


@dataclass(frozen=True)
class CodexHomeGrants:
    """The codex-home rows of a codex-backed dispatch; ``root`` itself is never granted.

    Why each row, and why everything else stays read-only:
    ``plans/os-sandbox-codex-home-writer-audit.md``.
    """

    root: Path
    sessions: Path
    tmp: Path
    thread_writer_locks: Path
    shell_snapshots: Path
    installation_id: Path
    auth: CodexAuthGrant | None = None

    def __post_init__(self) -> None:
        for name, path in self._named_rows():
            if not _strictly_inside(path, self.root):
                raise ValueError(
                    f'CodexHomeGrants: row {name}={path} does not lie strictly inside '
                    f'the codex home {self.root}'
                )

    def _named_rows(self) -> list[tuple[str, Path]]:
        """The one enumeration of the granted rows, which both validation and ``paths()`` read."""
        rows = [
            ('sessions', self.sessions), ('tmp', self.tmp),
            ('thread_writer_locks', self.thread_writer_locks),
            ('shell_snapshots', self.shell_snapshots), ('installation_id', self.installation_id),
        ]
        if self.auth is not None:
            rows += [('auth.credential_dir', self.auth.credential_dir), ('auth.lock', self.auth.lock)]
        return rows

    def paths(self) -> list[Path]:
        """The granted rows in contract order, the auth pair last when present."""
        return [path for _, path in self._named_rows()]


@dataclass(frozen=True)
class WriteSet:
    """The full writable-path set for one sandboxed agent invocation.

    One named field per contract row (INV-1: each row individually
    pinnable) plus ``writable_paths()``, the single aggregate list both
    sandbox backends consume (INV-5).
    """

    worktree: Path
    task_meta: Path
    task_root: Path
    git_objects: Path
    git_task_refs: Path
    git_task_reflogs: Path
    git_worktree_admin: Path
    uv_cache: Path
    tree_sitter_cache: Path
    claude_fleet: Path
    markup_guard_journal: Path
    tmp: Path
    dev: Path
    docs_main_git: Path | None = None
    docs_main_paths: tuple[Path, ...] = ()
    codex_home: CodexHomeGrants | None = None

    def __post_init__(self) -> None:
        if bool(self.docs_main_paths) != (self.docs_main_git is not None):
            raise ValueError(
                'WriteSet: docs_main_paths must be non-empty exactly when '
                f'docs_main_git is set; got docs_main_git={self.docs_main_git!r}, '
                f'docs_main_paths={self.docs_main_paths!r}'
            )
        if self.docs_main_git is None:
            return
        refused_roots = _docs_refused_roots(self.docs_main_git, self.worktree, self.task_meta)
        for path in self.docs_main_paths:
            reason = _docs_containment_refusal(self.docs_main_git.parent, path, refused_roots)
            if reason is not None:
                raise ValueError(f'WriteSet: docs_main_paths entry {path} is ungrantable: {reason}')

    def writable_paths(self) -> list[Path]:
        """The single aggregate writable-path list (INV-5) — contract
        order, order-preserving dedupe."""
        paths = [
            self.worktree,
            self.task_meta,
            self.task_root,
            self.git_objects,
            self.git_task_refs,
            self.git_task_reflogs,
            self.git_worktree_admin,
            self.uv_cache,
            self.tree_sitter_cache,
            self.claude_fleet,
            self.markup_guard_journal,
            *(self.codex_home.paths() if self.codex_home is not None else ()),
            self.tmp,
            self.dev,
        ]
        if self.docs_main_git is not None:
            paths.append(self.docs_main_git)
        paths.extend(self.docs_main_paths)
        seen: set[Path] = set()
        deduped: list[Path] = []
        for path in paths:
            if path not in seen:
                seen.add(path)
                deduped.append(path)
        return deduped

    def digest(self) -> str:
        """Stable sha256 hex digest of this writable-set — the SINGLE owner
        of the digest definition (INV-5 no-lockstep-duplication).

        Hashes the newline-joined, contract-ordered ``writable_paths()``
        strings. Because ``writable_paths()`` is deterministic (contract order
        + order-preserving dedupe) and resolves to absolute paths, the digest
        is reproducible across processes (pure ``hashlib``) yet per-worktree
        DISTINCT — exactly the "diff exactly what a given invocation could
        touch" property the OS-sandbox ``sandbox_applied`` event needs for
        operator diffing (β2, PRD §Goal 3 / INV-2). The emit site reads this;
        it never recomputes the hash.
        """
        joined = '\n'.join(str(p) for p in self.writable_paths())
        return hashlib.sha256(joined.encode('utf-8')).hexdigest()

    def is_foreign_task_meta(self, path: Path) -> bool:
        """Rows 2 and 2b are a dispatch's only ``.task-meta`` grants, so any
        other path inside the ``.task-meta`` base is another lane's or task's
        and unwritable here."""
        resolved = path.resolve()
        base = self.task_meta.parent
        return (
            resolved.is_relative_to(base)
            and resolved != base
            and not resolved.is_relative_to(self.task_meta)
            and not resolved.is_relative_to(self.task_root)
        )


_GITDIR_PREFIX = 'gitdir:'


def _parse_gitdir(worktree: Path) -> Path:
    """Read ``<worktree>/.git`` (a linked-worktree gitdir file) and return
    the resolved admindir it points at.

    Raises ``ValueError`` (naming the ``.git`` path) if it is missing, is a
    directory (a non-linked/main repo), or lacks a well-formed ``gitdir:``
    line with a non-empty value. A relative gitdir value is resolved
    against ``worktree`` — not the process cwd — matching git's own
    convention for relocatable worktrees.
    """
    git_path = worktree / '.git'
    if not git_path.is_file():
        raise ValueError(
            f'compute_write_set: expected a linked-worktree gitdir file at '
            f'{git_path}, but it is missing or not a regular file'
        )
    content = git_path.read_text()
    if not content.startswith(_GITDIR_PREFIX):
        raise ValueError(
            f"compute_write_set: {git_path} does not start with 'gitdir:': {content!r}"
        )
    value = content[len(_GITDIR_PREFIX):].strip()
    if not value:
        raise ValueError(f'compute_write_set: {git_path} has an empty gitdir value')
    admindir = Path(value)
    if not admindir.is_absolute():
        admindir = worktree / admindir
    return admindir.resolve()


def compute_write_set(
    worktree: Path, *, task_id: str, task_root: Path | None = None, home: Path | None = None,
    declared_files: object = None, backend: Backend = Backend.CLAUDE,
) -> WriteSet:
    """Derive the full writable-path set for a sandboxed agent invocation
    of task *task_id* rooted at ``worktree``.

    ``task_root`` is the task root the dispatch actually uses (the workflow
    passes its own, so a single-root eval dispatch is granted no
    ``task-<id>`` dir its parallel trials would share); ``None`` derives
    ``TaskArtifacts.task_root_for(worktree.parent, task_id)``.

    Pure: reads ``<worktree>/.git`` and resolves symlinks, but performs no
    filesystem writes; the carve-outs that must pre-exist are created by
    ``ensure_sandbox_dirs``. Fails loudly (``ValueError``) on a
    missing/malformed/directory ``.git``, and on a *task_id*
    ``TaskArtifacts.task_root_for`` refuses — fail-closed-friendly, honoring
    the loud-over-silent norm.

    ``home`` defaults to ``Path.home()``; tests should inject a hermetic
    tmp dir.

    ``declared_files`` is the task's declared file scope. When every entry is
    a docs path, the main checkout's ``.git`` and those paths are granted too
    (contract rows 12-13); any other value grants nothing extra.

    ``backend`` is the dispatch's parsed backend. Only ``Backend.CODEX``
    derives the codex-home rows (row 9c), rooted at ``home / '.codex'`` when
    ``home`` is injected, else at ``codex_login.codex_home``. It raises
    ``ValueError`` on a refreshable ChatGPT login a sandboxed codex could not
    commit a refresh for (``plans/os-sandbox-codex-home-writer-audit.md``
    §Auth layout).
    """
    return _derive_write_set(
        worktree,
        task_root if task_root is not None
        else TaskArtifacts.task_root_for(worktree.parent, task_id),
        home,
        declared_files,
        backend=backend,
    )


def write_set_of(artifacts: TaskArtifacts, *, home: Path | None = None) -> WriteSet:
    """The write set of the dispatch owning *artifacts*: its worktree, with
    its ``task_root`` as row 2b.

    Raises ``ValueError``, like ``compute_write_set``, on a worktree with no
    linked-worktree ``.git``.
    """
    return _derive_write_set(artifacts.worktree, artifacts.task_root, home)


def _derive_write_set(
    worktree: Path, task_root: Path, home: Path | None, declared_files: object = None,
    *, backend: Backend = Backend.CLAUDE,
) -> WriteSet:
    codex_grants = None
    if backend is Backend.CODEX:
        codex_grants = _codex_home_grants(
            home / '.codex' if home is not None else codex_home(os.environ),
        )
    home = home or Path.home()

    admindir = _parse_gitdir(worktree)
    main_git = admindir.parent.parent
    resolved_worktree = worktree.resolve()
    # .resolve() walks EVERY intermediate path component (not just the
    # trailing one), so a symlinked lane base (e.g. reify's symlinked
    # `.worktrees` mount, or a symlinked `<base>/.task-meta`) collapses
    # to the real directory landlock enforces on — see
    # TestTaskMetaSymlinkResolution in test_write_set.py.
    task_meta = TaskArtifacts.meta_root_for(worktree.parent, worktree.name).resolve()
    docs_main_git, docs_main_paths = _docs_main_rows(
        main_git, declared_files, _docs_refused_roots(main_git, resolved_worktree, task_meta),
    )

    return WriteSet(
        worktree=resolved_worktree,
        task_meta=task_meta,
        task_root=task_root.resolve(),
        git_objects=(main_git / 'objects').resolve(),
        git_task_refs=(main_git / 'refs' / 'heads' / 'task').resolve(),
        git_task_reflogs=(main_git / 'logs' / 'refs' / 'heads' / 'task').resolve(),
        git_worktree_admin=admindir,
        uv_cache=(home / '.cache' / 'uv').resolve(),
        # The tree-sitter grammar cache SUBDIR only — never the ~/.cache
        # parent, which would grant every other tool cache living there.
        tree_sitter_cache=(home / '.cache' / 'tree-sitter').resolve(),
        claude_fleet=(home / '.claude' / 'fleet').resolve(),
        markup_guard_journal=markup_guard_journal_dir(
            worktree_store_root(resolved_worktree, main_git.parent),
        ).resolve(),
        tmp=Path('/tmp'),
        dev=Path('/dev'),
        docs_main_git=docs_main_git,
        docs_main_paths=docs_main_paths,
        codex_home=codex_grants,
    )


def _codex_home_grants(codex_root: Path) -> CodexHomeGrants:
    root = codex_root.resolve()
    return CodexHomeGrants(
        root=root,
        sessions=root / 'sessions',
        tmp=root / 'tmp',
        thread_writer_locks=root / 'thread-writer-locks',
        shell_snapshots=root / 'shell_snapshots',
        installation_id=root / 'installation_id',
        auth=_codex_auth_grant(root),
    )


def _codex_auth_grant(root: Path) -> CodexAuthGrant | None:
    """The one auth rule (``plans/os-sandbox-codex-home-writer-audit.md`` §Auth layout).

    Only ``<root>/auth`` is ever granted as the credential dir: any other
    subdirectory may be a prompt or code surface the audit denies (``skills/``,
    ``rules/``, ``plugins/``), so a login resolving there is refused like a
    regular-file one."""
    auth_json = root / 'auth.json'
    resolved = auth_json.resolve()
    credential_dir = root / 'auth'
    if auth_json.exists() and resolved.parent == credential_dir:
        return CodexAuthGrant(credential_dir=credential_dir, lock=root / 'auth.lock')
    if chatgpt_login_present({'CODEX_HOME': str(root)}):
        raise ValueError(
            f'compute_write_set: the codex ChatGPT login at {auth_json} (resolving to '
            f'{resolved}) does not lie in the dedicated credential dir {credential_dir}. '
            'A sandboxed codex can commit an OAuth refresh only beside a credential in that '
            'directory, and a refresh it cannot commit spends the rotating refresh '
            f'token. Migrate the layout: see {_CODEX_AUDIT_DOC} §Auth layout'
        )
    return None


def _docs_refused_roots(main_git: Path, worktree: Path, task_meta: Path) -> tuple[Path, ...]:
    """What a docs grant may neither lie in nor contain: the git dir, the task
    store, and the lane and ``.task-meta`` bases, which keeps rows 2 and 2b
    the only ``.task-meta`` grants (``WriteSet.is_foreign_task_meta``).

    A base that holds the project root beside its lanes is dropped: every
    lane in it already lies outside the root."""
    root = main_git.parent
    candidates = (main_git, (root / '.taskmaster').resolve(), worktree.parent, task_meta.parent)
    return tuple(r for r in candidates if not _strictly_inside(root, r))


def _docs_containment_refusal(
    root: Path, grant: Path, refused_roots: tuple[Path, ...],
) -> str | None:
    if not _strictly_inside(grant, root):
        return f'it resolves to {grant}, not strictly inside {root}'
    for refused in refused_roots:
        if grant.is_relative_to(refused) or refused.is_relative_to(grant):
            return f'{grant} overlaps {refused}, which is never granted'
    return None


def _docs_main_rows(
    main_git: Path, declared_files: object, refused_roots: tuple[Path, ...],
) -> tuple[Path | None, tuple[Path, ...]]:
    docs = docs_only_paths(declared_files)
    if not docs:
        return None, ()
    if main_git.name != '.git' or not main_git.is_dir():
        logger.warning(
            'compute_write_set: docs-only declared files %s, but the common git '
            'dir %s is not a <project_root>/.git; no main-checkout grant',
            [str(rel) for rel in docs], main_git,
        )
        return None, ()
    paths = _resolve_docs_paths(main_git.parent.resolve(), docs, refused_roots)
    return (main_git, paths) if paths else (None, ())


def _resolve_docs_paths(
    root: Path, docs: tuple[PurePosixPath, ...], refused_roots: tuple[Path, ...],
) -> tuple[Path, ...]:
    grants: dict[Path, None] = {}
    for rel in docs:
        grant = _narrowest_grant(root, rel, refused_roots)
        if grant is not None:
            grants[grant] = None
    return tuple(grants)


def _narrowest_grant(
    root: Path, rel: PurePosixPath, refused_roots: tuple[Path, ...],
) -> Path | None:
    """The narrowest grant under *root* that lets *rel* be written: the path
    itself when it exists, else its nearest existing ancestor directory. A
    directory grant must lie in a top-level docs dir, so it never exposes a
    non-docs file."""
    target = (root / rel).resolve()
    grant = target if target.exists() else next(a for a in target.parents if a.exists())
    reason = (
        _docs_containment_refusal(root, grant, refused_roots)
        or _docs_shape_refusal(root, target, grant)
    )
    if reason is not None:
        logger.warning(
            'compute_write_set: not granting declared docs path %s: %s', rel, reason,
        )
        return None
    return grant


def _docs_shape_refusal(root: Path, target: Path, grant: Path) -> str | None:
    if grant.is_dir():
        if is_in_docs_tree(PurePosixPath(*grant.relative_to(root).parts)):
            return None
        return (
            f'{grant} is a directory outside a top-level docs dir, so granting it '
            'would expose non-docs files'
        )
    if grant != target:
        return f'its nearest existing ancestor {grant} is not a directory'
    if not grant.is_file():
        return f'{grant} is not a regular file or directory'
    return None


def ensure_codex_home(grants: CodexHomeGrants) -> None:
    """Fail-loud pre-creation of the codex rows: a missing thread-writer-locks/tmp is fatal to codex
    init, and a missing auth.lock re-opens the refresh-burn hazard (``plans/os-sandbox-codex-home-writer-audit.md``)."""
    for path in (grants.sessions, grants.tmp, grants.thread_writer_locks, grants.shell_snapshots):
        path.mkdir(parents=True, exist_ok=True)
    if grants.auth is not None:
        grants.auth.lock.touch(exist_ok=True)


def ensure_sandbox_dirs(write_set: WriteSet) -> list[Path]:
    """Side-effecting pre-creation of every carve-out that must exist before
    the sandbox is built. The claude carve-outs are best-effort, and the tuple
    below is the one list of them; the codex rows are fail-loud (last paragraph).

    ``compute_write_set`` is intentionally PURE (no makedirs — pinned by
    ``test_purity_no_makedirs_side_effect``), yet neither backend can grant a
    nonexistent writable path: bwrap binds a writable extra only if it is an
    existing file or dir (``shared/src/shared/sandbox/bwrap.py::build_bwrap_command``),
    and landlock skips any other path
    (``shared/src/shared/sandbox/landlock_exec.py::_add_path``). Both merely warn and
    drop the grant. The agent cannot create these dirs from inside either,
    because their parents ``~/.claude``, ``~/.cache`` and the store root's
    ``data/`` (for ``markup_guard_journal``) are read-only under both
    backends. So the orchestrator materializes them OUTSIDE the sandbox,
    once, before dispatch. Kept SEPARATE from the pure derivation but
    co-located with the single-source ``WriteSet`` (PRD D11).

    ``uv_cache`` is deliberately absent: ``uv`` itself runs outside the sandbox
    (verify, cold pre-provisioning) and materializes ``~/.cache/uv`` there.
    Tree-sitter grammar builds run INSIDE the sandbox, so nothing outside it
    would ever create ``~/.cache/tree-sitter``.

    Returns the paths whose ``mkdir`` raised ``OSError``; an empty list means
    every carve-out exists after the call (created or already present). Each
    path is attempted independently, so one failure never suppresses the
    rest. Does no logging: the caller (``TaskWorkflow._ensure_sandbox_dirs``)
    owns the operator-facing warning and the ``task_id`` triage context.

    The codex rows, when present, are created first by ``ensure_codex_home``
    and are fail-loud: its ``OSError`` propagates instead of being returned.
    """
    if write_set.codex_home is not None:
        ensure_codex_home(write_set.codex_home)
    failed: list[Path] = []
    for path in (
        write_set.claude_fleet, write_set.tree_sitter_cache, write_set.markup_guard_journal,
    ):
        try:
            path.mkdir(parents=True, exist_ok=True)
        except OSError:
            failed.append(path)
    return failed


_TOOL_CACHE_REDIRECTS: tuple[tuple[str, str], ...] = (
    ('npm_config_cache', 'npm-cache'),
)


def sandbox_tool_env(write_set: WriteSet) -> dict[str, str]:
    """The pure-cache env vars a sandboxed role gets, each redirected to a
    subdir of contract row 2b (the dispatch's task root, by default
    ``.task-meta/task-<id>/``), which
    ``orchestrator/src/orchestrator/task_meta_gc.py::TaskMetaGc`` reclaims once
    the task is terminal. PURE like ``compute_write_set``: no mkdir, since
    row 2b exists from ``TaskArtifacts.init`` and the tool creates its own cache
    dir beneath it. Callers layer it UNDER every config env layer. Policy,
    including which vars are deliberately absent and why:
    ``docs/sandbox-fleet-status.md`` §Tool caches.
    """
    return {var: str(write_set.task_root / subdir) for var, subdir in _TOOL_CACHE_REDIRECTS}
