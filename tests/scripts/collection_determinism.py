"""Pure helpers for diffing two processes' pytest collections, and choosing which members to diff.

pytest-xdist aborts a session when its workers' ordered node-ID lists differ,
so ``test_collection_determinism.py`` collects each member whose addopts apply
no worker count in two processes and compares the lists these helpers read off
``pytest --collect-only -q``. It reads no files itself: the caller passes the
discovered pytest configs.
"""

from __future__ import annotations

import shlex
from collections.abc import Iterator, Mapping, Sequence

from orchestrator.verify_cmd import applied_worker_count

_ROOT_CONFIG_NAME = '.'
_END = '<end of list>'


def collected_node_ids(collect_only_stdout: str) -> list[str]:
    """The node IDs ``pytest --collect-only -q`` printed, in order.

    The listing is the output's first block; it ends at the first blank line,
    before the timed "N tests collected in Xs" summary and any warnings section.
    """
    node_ids: list[str] = []
    for line in collect_only_stdout.lstrip('\n').splitlines():
        if not line.strip():
            break
        if '::' in line:
            node_ids.append(line)
    return node_ids


def collection_divergence(first: Sequence[str], second: Sequence[str]) -> str | None:
    """None when the two ordered lists are identical, else where and how they differ.

    A reorder alone is a divergence: xdist compares ordered lists.
    """
    if list(first) == list(second):
        return None
    index = next(
        (i for i, (a, b) in enumerate(zip(first, second, strict=False)) if a != b),
        min(len(first), len(second)),
    )
    at_first = first[index] if index < len(first) else _END
    at_second = second[index] if index < len(second) else _END
    only_first = sorted(set(first) - set(second))
    only_second = sorted(set(second) - set(first))
    return (
        f'the collections diverge at index {index}: {at_first!r} vs {at_second!r}; '
        f'only in the first: {only_first}; only in the second: {only_second}'
    )


def serial_default_members(configs: Mapping[str, Mapping[str, object]]) -> Iterator[str]:
    """Each workspace member in *configs* whose ``addopts`` apply no xdist worker count.

    *configs* maps a member name to its ``[tool.pytest.ini_options]``, with
    ``'.'`` naming the repo root, which is never yielded.
    """
    for member, ini_options in configs.items():
        if member == _ROOT_CONFIG_NAME:
            continue
        if applied_worker_count(_addopts_tokens(ini_options.get('addopts'))) is None:
            yield member


def _addopts_tokens(addopts: object) -> list[str]:
    if isinstance(addopts, str):
        return shlex.split(addopts)
    if isinstance(addopts, list):
        return [token for token in addopts if isinstance(token, str)]
    return []
