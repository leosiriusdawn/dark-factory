"""A curator combine keeps the target's delivered_checks premises byte-for-byte (task 4700).

The premise is nested inside each ``metadata.delivered_checks`` entry, never a
top-level key, so the merge-mode combine write (task 3446) carries it along.
This pins that for the new field, through the real submit stack.
"""

from __future__ import annotations

import pytest
from _submit_stack import CuratorScript, Stack
from _submit_stack import curator_script as curator_script
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from _submit_stack import stack as stack

from fused_memory.middleware.curator_types import CuratorDecision, RewrittenTask

_CHECKS = [
    {
        'name': 'no-legacy-shim',
        'kind': 'path',
        'expect': 'absent',
        'paths': ['src/app/legacy_shim.py'],
        'premise': {'stated': 'nothing imports the legacy shim', 'as_of': '2026-08-24'},
    },
]
_REWRITE = RewrittenTask(
    title='Retire the src/app legacy shim',
    description='Fold both shim retirements into one task.',
    details='- drop the shim\n- drop its callers',
    files_to_modify=['src/app/legacy_shim.py', 'src/app/caller.py'],
    priority='medium',
)


@pytest.mark.asyncio
async def test_a_combine_keeps_the_targets_premise_carrying_checks(
    stack: Stack, curator_script: CuratorScript,
) -> None:
    target_title = 'Retire the legacy shim'
    target = await stack.file_normal(
        title=target_title,
        description='Delete src/app/legacy_shim.py.',
        metadata={'files': ['src/app/legacy_shim.py'], 'delivered_checks': _CHECKS},
    )
    curator_script.decisions.append(CuratorDecision(
        action='combine', target_id=target, target_fingerprint=target_title,
        rewritten_task=_REWRITE, justification='the same shim',
    ))

    _ticket, resolved = await stack.submit(
        title='Drop the legacy shim callers',
        description='Remove every caller of src/app/legacy_shim.py.',
        metadata={'files': ['src/app/caller.py']},
    )

    assert {key: resolved.get(key) for key in ('status', 'task_id')} == {
        'status': 'combined', 'task_id': target,
    }
    assert (await stack.metadata(target))['delivered_checks'] == _CHECKS
