"""Pin a test command's ini-literal pytest-xdist worker count to an explicit ``-n``, per `&&` segment for a chain.

Which role applies it: the comment block above ``verify_admission_pytest_n``
in ``dark-factory-orchestrator.yaml``.
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable

from orchestrator.verify_cmd import (
    ChainSegment,
    apply_pytest_numprocesses_to_segments,
    ini_literal_governs_worker_count,
    override_ini_literal_worker_count,
    parse_config_command,
    render,
)
from orchestrator.verify_plan import governing_addopts

WorktreeReader = Callable[[str], str | None]


def pin_ini_literal_worker_count(command: str, n: str, worktree_reader: WorktreeReader) -> str:
    """*command* with ``-n <n>`` on each pytest invocation whose governing addopts pin a literal worker count.

    *worktree_reader* reads worktree-root-relative paths. Anything not pinned
    comes back byte-identical.
    """
    parsed = parse_config_command(command)
    if parsed.raw is None:
        rewritten = override_ini_literal_worker_count(
            parsed, governing_addopts(parsed, worktree_reader), n,
        )
        return command if rewritten is parsed else render(rewritten)

    def selects(segment: ChainSegment) -> bool:
        segment_cmd = parse_config_command(segment.command)
        return ini_literal_governs_worker_count(
            segment_cmd,
            governing_addopts(segment_cmd, _reader_under(worktree_reader, segment.cwd_rel)),
        )

    return apply_pytest_numprocesses_to_segments(command, n, selects)


def _reader_under(reader: WorktreeReader, cwd_rel: str) -> WorktreeReader:
    """*reader* rebased at *cwd_rel*, so the addopts walk stops at a segment's own cwd."""
    if cwd_rel == '.':
        return reader
    return lambda rel: reader(posixpath.normpath(posixpath.join(cwd_rel, rel)))
