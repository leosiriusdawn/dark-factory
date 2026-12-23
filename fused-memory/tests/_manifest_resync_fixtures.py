"""PRD-family arrange for the capability-manifest re-sync tests, on a real repo on main.

Shared by ``test_manifest_resync.py`` (the MCP tool) and
``test_manifest_resync_sweep.py`` (the periodic sweep). Its shape is copied
from ``test_commit_planning_manifest_root.py::write_prd_family`` and
``::submit_planned``, never imported from it: a test module is not a library.

Every check is a ``kind: grep``, ``expect: present`` over ``seed.txt``. A
pattern absent from the seed tree lints sound; :data:`VACUOUS_PATTERN` is in
``seed.txt`` already, so the polarity lint rejects it as vacuous_present.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from _fm_git_repos import git_stdout
from _hermetic_task_stack import HermeticTaskStack

#: What ``_fm_git_repos._init_git_repo`` commits into ``seed.txt``.
VACUOUS_PATTERN = 'seed'

#: ``(capability name, grep pattern)``.
Cap = tuple[str, str]
#: ``(label, task_id or None, capabilities)``.
Block = tuple[str, int | str | None, Sequence[Cap]]

FIRST: Cap = ('first_cap', 'FutureSymbolOne')
SECOND: Cap = ('second_cap', 'FutureSymbolTwo')
THIRD: Cap = ('third_cap', 'FutureSymbolThree')


def sidecar_rel(stem: str) -> str:
    return f'plans/{stem}-prd.capability-manifest.yaml'


def sidecar_yaml(stem: str, blocks: Sequence[Block]) -> str:
    """A valid sidecar for ``plans/<stem>-prd.md`` holding *blocks* in order."""
    text = f'prd: plans/{stem}-prd.md\nschema_version: 1\ntasks:\n'
    for label, task_id, caps in blocks:
        text += (
            f'  - label: {label}\n'
            f"    task_id: {'null' if task_id is None else int(task_id)}\n"
            f'    title: Block {label}\n'
            f'    capabilities:\n'
        )
        for name, pattern in caps:
            text += (
                f'      - name: {name}\n'
                f"        binding: 'grep for {pattern}'\n"
                f'        verdict: PASS\n'
                f'        delivered_check:\n'
                f'          kind: grep\n'
                f"          pattern: '{pattern}'\n"
                f'          expect: present\n'
                f'          paths:\n'
                f'            - seed.txt\n'
            )
    return text


def write_prd_family(root: Path, stem: str, blocks: Sequence[Block]) -> Path:
    """Write ``plans/<stem>-prd.md``, its ``.capability-manifest.md`` twin and the YAML sidecar; return the sidecar."""
    plans = root / 'plans'
    plans.mkdir(parents=True, exist_ok=True)
    (plans / f'{stem}-prd.md').write_text(f'# {stem} PRD\n', encoding='utf-8')
    (plans / f'{stem}-prd.capability-manifest.md').write_text(
        f'# {stem} capability manifest\n', encoding='utf-8',
    )
    sidecar = root / sidecar_rel(stem)
    sidecar.write_text(sidecar_yaml(stem, blocks), encoding='utf-8')
    return sidecar


def commit_all(root: Path, message: str) -> str:
    """Commit everything in *root*; return the new HEAD sha."""
    git_stdout(root, 'add', '-A')
    git_stdout(root, 'commit', '-q', '--no-verify', '-m', message)
    return git_stdout(root, 'rev-parse', 'HEAD')


def producer_metadata(stem: str, label: str = 'alpha') -> dict[str, Any]:
    return {'files': ['seed.txt'], 'prd_path': f'plans/{stem}-prd.md', 'prd_task_label': label}


async def submit_planned(stack: HermeticTaskStack, root: Path, metadata: dict[str, Any]) -> str:
    submitted = await stack.call('submit_task', {
        'project_root': str(root),
        # Per PRD and label: two producers titled alike are combined at submit.
        'title': f"Producer for {metadata.get('prd_path')} {metadata.get('prd_task_label')}",
        'planning_mode': True,
        'metadata': metadata,
    })
    assert submitted.get('status') == 'deferred', submitted
    return str(submitted['task_id'])


async def stamped_producer(
    stack: HermeticTaskStack, root: Path, stem: str, caps: Sequence[Cap], label: str = 'alpha',
) -> str:
    """Commit a PRD family with one *label* block, release its producer, and commit the stamp to main.

    Returns the producer's id. Afterwards main holds the stamped sidecar and the
    producer carries delivered_checks plus its delivered_checks_stamp.
    """
    write_prd_family(root, stem, [(label, None, caps)])
    commit_all(root, f'prd: {stem}')
    task_id = await submit_planned(stack, root, producer_metadata(stem, label))
    result = await stack.call('commit_planning', {'project_root': str(root), 'task_ids': task_id})
    assert 'manifest_stamping_action_required' not in result, result
    commit_all(root, f'stamp {stem}')
    return task_id


async def task_metadata(stack: HermeticTaskStack, root: Path, task_id: str) -> dict[str, Any]:
    task = await stack.call('get_task', {'id': task_id, 'project_root': str(root)})
    return task['metadata']


def check_names(metadata: dict[str, Any]) -> list[str]:
    return [check['name'] for check in metadata.get('delivered_checks', [])]
