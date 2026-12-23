"""The path hold: a project holds a filing behind its path holder when it names a listed path (task 11766).

Config ``holders.path_holds.<project_id>`` names the holder, a tracked TOML file whose ``files``
array lists repo-relative paths (a trailing slash names a directory), and a release key that
exempts a filing. See docs/task-authoring.md §3.4.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _submit_stack import HoldersFactory, Seed, Stack, built_stack
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from pydantic import ValidationError
from shared.followup_hold_records import FOLLOWUP_HOLD_METADATA_KEY

from fused_memory.config.holders import HoldersConfig, PathHoldConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.middleware.curator_types import PreparedCandidate
from fused_memory.middleware.path_hold import (
    PathHoldUnavailableError,
    held_paths,
    matches_held_path,
)
from fused_memory.models.scope import resolve_project_id

pytestmark = pytest.mark.medium

_HOLD_FILE = 'docs/hold.toml'


_ROOT = '/srv/proj'


@pytest.mark.parametrize(('files', 'held'), [
    (['src/engine.py'], ['src/engine.py']),
    (['src/engine/core.py'], ['src/engine/']),
    (['src/unlisted.py', 'src/engine.py'], ['src/engine.py']),
    (['src/engine/'], ['src/engine/']),
    (['./src/engine.py'], ['src/engine.py']),
    ([f'{_ROOT}/src/engine/core.py'], ['src/engine/']),
    (['src//engine/./core.py'], ['src/engine/']),
    (['src/engine/core.py'], ['./src/engine/']),
], ids=[
    'exact-file', 'under-directory', 'any-one-of-several', 'the-directory-itself', 'dot-slash-prefixed-file',
    'absolute-file-under-the-root', 'uncollapsed-file', 'dot-slash-prefixed-listed-directory',
])
def test_a_listed_path_holds(files: list[str], held: list[str]) -> None:
    assert matches_held_path(files, held, project_root=_ROOT)


@pytest.mark.parametrize(('files', 'held'), [
    (['src/engine_v2/core.py'], ['src/engine/']),
    (['src/engine.py.bak'], ['src/engine.py']),
    (['src/engine'], ['src/engine/']),
    ([], ['src/engine/']),
    (['/srv/other/src/engine.py'], ['src/engine.py']),
    (['/srv/proj-old/src/engine.py'], ['src/engine.py']),
], ids=[
    'directory-name-prefix-sibling', 'file-name-prefix-sibling', 'directory-name-without-slash', 'no-files',
    'absolute-file-outside-the-root', 'absolute-file-under-a-sibling-root',
])
def test_a_name_prefix_never_holds(files: list[str], held: list[str]) -> None:
    assert not matches_held_path(files, held, project_root=_ROOT)


def _write_hold_file(root: Path, text: str) -> None:
    path = root / _HOLD_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_the_list_is_the_toml_files_array(tmp_path: Path) -> None:
    _write_hold_file(tmp_path, (
        'holder = 7\n'
        "files = ['src/engine/', 'src/engine.py']\n"
        "registration_only = ['src/lib.rs']\n"
    ))

    assert held_paths(str(tmp_path), _HOLD_FILE) == ('src/engine/', 'src/engine.py')


@pytest.mark.parametrize('text', [
    None,
    'files = [',
    'holder = 7\n',
    "files = ['src/engine.py', 3]\n",
    "files = ['src/engine.py', '']\n",
], ids=['missing', 'invalid-toml', 'files-absent', 'non-string-entry', 'empty-string-entry'])
def test_an_unreadable_list_is_refused(tmp_path: Path, text: str | None) -> None:
    if text is not None:
        _write_hold_file(tmp_path, text)

    with pytest.raises(PathHoldUnavailableError) as caught:
        held_paths(str(tmp_path), _HOLD_FILE)

    assert _HOLD_FILE in str(caught.value)


def test_the_unavailable_error_says_nothing_was_created() -> None:
    error = PathHoldUnavailableError(project_id='proj', paths_file=_HOLD_FILE, reason='it is missing')

    wire = error.to_error_dict()

    assert {key: wire[key] for key in ('error', 'error_type', 'project_id', 'paths_file', 'reason')} == {
        'error': 'path_hold_unavailable',
        'error_type': 'PathHoldUnavailableError',
        'project_id': 'proj',
        'paths_file': _HOLD_FILE,
        'reason': 'it is missing',
    }
    assert 'docs/task-authoring.md §3.4' in wire['hint']
    assert 'created no task' in str(error)


def test_a_path_hold_rule_validates() -> None:
    rule = PathHoldConfig(holder=7, paths_file=_HOLD_FILE, release_key='old_core_release')

    assert (rule.holder, rule.paths_file, rule.release_key) == (7, _HOLD_FILE, 'old_core_release')


@pytest.mark.parametrize('overrides', [
    {'holder': 0},
    {'paths_file': '/etc/hold.toml'},
    {'paths_file': 'docs/../hold.toml'},
    {'release_key': 'bad key!'},
], ids=['holder-zero', 'absolute-paths-file', 'dot-dot-paths-file', 'malformed-release-key'])
def test_a_malformed_path_hold_rule_is_refused(overrides: dict[str, object]) -> None:
    fields: dict[str, object] = {
        'holder': 7, 'paths_file': _HOLD_FILE, 'release_key': 'old_core_release', **overrides,
    }

    with pytest.raises(ValidationError):
        PathHoldConfig.model_validate(fields)


_RULE = {'holder': 7, 'paths_file': _HOLD_FILE, 'release_key': 'old_core_release'}


def test_path_holds_are_keyed_by_canonical_project_id() -> None:
    config = FusedMemoryConfig.model_validate({'holders': {'path_holds': {'my-proj': _RULE}}})

    assert list(config.holders.path_holds) == ['my_proj']
    assert config.holders.path_holds['my_proj'] == PathHoldConfig(**_RULE)


def test_two_keys_naming_one_project_are_refused() -> None:
    with pytest.raises(ValidationError) as caught:
        FusedMemoryConfig.model_validate({'holders': {'path_holds': {'my-proj': _RULE, 'my_proj': _RULE}}})

    assert "'my-proj'" in str(caught.value)
    assert "'my_proj'" in str(caught.value)


def test_a_path_shaped_project_key_is_refused() -> None:
    with pytest.raises(ValidationError) as caught:
        FusedMemoryConfig.model_validate({'holders': {'path_holds': {'a/b': _RULE}}})

    assert 'a/b' in str(caught.value)


def test_no_path_hold_is_configured_by_default() -> None:
    assert FusedMemoryConfig().holders.path_holds == {}


# Filing through the real submit stack: both creation paths apply the path hold.

_OLD_CORE = 'old_core_holder'
_RELEASE_KEY = 'old_core_release'
_HOLDER_METADATA: dict[str, Any] = {
    _OLD_CORE: {'project_id': 'proj', 'decided_by': 'Leo', 'decided_at': '2026-11-24'},
    'deferred_watch': 'The old evaluation core holder never dispatches.',
    'task_kind': 'deterministic', 'always_escalates': True, 'execution_class': 'decision',
}


_MISSING_HOLDER = 404


def _path_hold(*, register: bool = True, holder: int | None = None) -> HoldersFactory:
    """A seeded path holder, and the project's path hold over src/engine/ and src/engine.py.

    *register* False leaves ``old_core_holder`` unregistered; *holder* configures that id instead
    of the seeded holder's.
    """
    async def build(root: str, seed: Seed) -> HoldersConfig:
        _write_hold_file(Path(root), "files = ['src/engine/', 'src/engine.py']\n")
        seeded = await seed('Old evaluation core holder', _HOLDER_METADATA)
        return HoldersConfig(
            markers=[_OLD_CORE] if register else [],
            path_holds={resolve_project_id(root): PathHoldConfig(
                holder=int(seeded) if holder is None else holder, paths_file=_HOLD_FILE, release_key=_RELEASE_KEY,
            )},
        )

    return build


@pytest_asyncio.fixture
async def stack(tmp_path: Path) -> AsyncIterator[Stack]:
    """The submit stack, built with a registered path holder and its project's path hold."""
    async with built_stack(tmp_path, holders=_path_hold()) as built:
        yield built


def _path_holder(stack: Stack) -> str:
    """The holder id the stack's path hold was built with."""
    return str(stack.config.holders.path_holds[resolve_project_id(stack.root)].holder)


async def _file(stack: Stack, title: str, files: list[str], *, priority: str = 'medium', **args: Any) -> str:
    metadata = {'files': files, **args.pop('metadata', {})}
    return await stack.file_normal(
        title=title, description=f'{title}: one change.', priority=priority, metadata=metadata, **args,
    )


@pytest.mark.asyncio
async def test_a_filing_naming_a_held_path_is_born_behind_the_holder(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder = _path_holder(stack)

    task_id = await _file(stack, 'Rework the engine core', ['src/engine/core.py'], metadata={'prd_path': 'plans/x.md'})

    assert await stack.dependencies(task_id) == [holder]
    assert FOLLOWUP_HOLD_METADATA_KEY not in await stack.metadata(task_id)


@pytest.mark.asyncio
async def test_a_planning_mode_filing_naming_a_held_path_is_born_behind_the_holder(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder = _path_holder(stack)

    task_id = await stack.file_planned(
        title='PRD leaf: split the engine', description='A planning-mode birth.', priority='medium',
        metadata={'files': ['src/engine.py']},
    )

    row = await stack.row(task_id)
    assert row['status'] == 'deferred'
    assert await stack.dependencies(task_id) == [holder]
    assert row['metadata']['human_decomposed'] is True


@pytest.mark.asyncio
async def test_a_held_filing_keeps_the_dependencies_its_caller_named(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder = _path_holder(stack)
    upstream = await stack.seed('Ship the new evaluator', {})

    task_id = await _file(stack, 'Rework the engine core', ['src/engine/core.py'], dependencies=upstream)

    assert sorted(await stack.dependencies(task_id)) == sorted([upstream, holder])


@pytest.mark.asyncio
async def test_a_filing_naming_only_a_name_prefix_sibling_is_not_held(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    task_id = await _file(stack, 'Rework the v2 engine', ['src/engine_v2/core.py'])

    assert await stack.dependencies(task_id) == []


@pytest.mark.asyncio
async def test_a_released_filing_is_not_held(stack: Stack, curator_creates: list[PreparedCandidate]) -> None:
    release = {'reason': 'r', 'approved_by': 'Leo', 'approved_at': '2026-11-26'}

    task_id = await _file(stack, 'Rework the engine core', ['src/engine/core.py'], metadata={_RELEASE_KEY: release})

    assert await stack.dependencies(task_id) == []


@pytest.mark.asyncio
async def test_a_low_follow_up_naming_a_held_path_waits_behind_both_holders(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder = _path_holder(stack)

    task_id = await _file(
        stack, 'The engine swallows the timeout', ['src/engine/core.py'], priority='low',
        metadata={'source': 'agent-followup', 'spawn_context': 'agent_followup', 'spawned_from': '101'},
    )

    [followup_holder] = await stack.holder_ids()
    assert sorted(await stack.dependencies(task_id)) == sorted([holder, followup_holder])
    assert str((await stack.metadata(task_id))[FOLLOWUP_HOLD_METADATA_KEY]['holder']) == followup_holder


@pytest.mark.asyncio
async def test_an_unreadable_list_fails_a_ticket_filing_naming_files(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    (Path(stack.root) / _HOLD_FILE).unlink()
    count_before = await stack.task_count()

    _ticket, resolved = await stack.submit(
        title='Rework the engine core', description='One change.', priority='medium',
        metadata={'files': ['src/engine/core.py']},
    )

    assert resolved.get('status') == 'failed', resolved
    assert _HOLD_FILE in resolved['reason'], resolved
    assert await stack.task_count() == count_before

    unfiled = await stack.file_normal(title='Rename the evaluator', description='No files.', priority='medium')

    assert await stack.dependencies(unfiled) == []


@pytest.mark.asyncio
async def test_an_unreadable_list_fails_a_planning_mode_filing_naming_files(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    (Path(stack.root) / _HOLD_FILE).unlink()
    count_before = await stack.task_count()

    answer = await stack.call(
        'submit_task', planning_mode=True, title='PRD leaf: split the engine',
        description='A planning-mode birth.', priority='medium', metadata={'files': ['src/engine.py']},
    )

    assert answer.get('error_type') == 'PathHoldUnavailableError', answer
    assert await stack.task_count() == count_before


@pytest.mark.asyncio
async def test_an_unregistered_path_holder_fails_the_filing(
    tmp_path: Path, curator_creates: list[PreparedCandidate],
) -> None:
    async with built_stack(tmp_path, holders=_path_hold(register=False)) as stack:
        holder = _path_holder(stack)
        count_before = await stack.task_count()

        _ticket, resolved = await stack.submit(
            title='Rework the engine core', description='One change.', priority='medium',
            metadata={'files': ['src/engine/core.py']},
        )

        assert resolved.get('status') == 'failed', resolved
        assert f'holder task {holder} ' in resolved['reason'], resolved
        assert 'registered holder marker' in resolved['reason'], resolved
        assert await stack.task_count() == count_before


@pytest.mark.asyncio
async def test_a_missing_path_holder_fails_the_filing(
    tmp_path: Path, curator_creates: list[PreparedCandidate],
) -> None:
    async with built_stack(tmp_path, holders=_path_hold(holder=_MISSING_HOLDER)) as stack:
        count_before = await stack.task_count()

        _ticket, resolved = await stack.submit(
            title='Rework the engine core', description='One change.', priority='medium',
            metadata={'files': ['src/engine/core.py']},
        )

        assert resolved.get('status') == 'failed', resolved
        assert f'holder task {_MISSING_HOLDER} does not exist' in resolved['reason'], resolved
        assert await stack.task_count() == count_before


@pytest.mark.asyncio
async def test_a_released_path_holder_holds_nothing(stack: Stack, curator_creates: list[PreparedCandidate]) -> None:
    holder = _path_holder(stack)
    released = await stack.call('set_task_status', id=holder, status='cancelled', cancel_reason={'kind': 'moot'}, release_holder=True)
    assert 'error' not in released, released

    task_id = await _file(stack, 'Rework the engine core', ['src/engine/core.py'])

    assert await stack.dependencies(task_id) == []
