"""Each merge verify's per-file run reasons, decoded over the enumeration of the tree it verified.

Synchronous (git through merge_test_schedule.git_reads), so call it off the loop thread. A block that cannot be
decoded is a value naming why, never an error.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from orchestrator.merge_test_schedule.git_reads import ScheduleGit
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, enumerate_test_files
from orchestrator.merge_test_schedule.run_reason_code import FileRunCode, decode_run_reasons
from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.merge_verified_trees import (
    MalformedScheduleBlock,
    MergeVerify,
    NoScheduleBlock,
    ScheduleRunReasons,
)
from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.stage1.key_inputs import test_file_of


@dataclass(frozen=True)
class FileReasons:
    """Each test file of the merge verify's tree, repo-relative, and its run reason at that dispatch."""

    files: Mapping[str, FileRunCode]


@dataclass(frozen=True)
class NoBlock:
    """The merge verify's event carries no run-reason code."""


@dataclass(frozen=True)
class Undecodable:
    """The merge verify's code could not be decoded; *detail* says why."""

    detail: str


MergeVerifyReasons = FileReasons | NoBlock | Undecodable


def read_run_reasons(verifies: Sequence[MergeVerify], git: ScheduleGit) -> Mapping[int, MergeVerifyReasons]:
    """Each merge verify's run reasons by event id; each commit's tree is read once, and only for a block."""
    enumerations: dict[str, tuple[str, ...] | None] = {}
    reasons: dict[int, MergeVerifyReasons] = {}
    for verify in verifies:
        match verify.run_reasons:
            case NoScheduleBlock():
                reasons[verify.event_id] = NoBlock()
            case MalformedScheduleBlock(reason=reason):
                reasons[verify.event_id] = Undecodable(reason)
            case ScheduleRunReasons() as block:
                reasons[verify.event_id] = _decoded(verify.merge_sha, block, git, enumerations)
    return reasons


def _decoded(
    sha: str | None, block: ScheduleRunReasons, git: ScheduleGit, enumerations: dict[str, tuple[str, ...] | None]
) -> MergeVerifyReasons:
    if sha is None:
        return Undecodable('the merge verify names no commit (merge_sha None)')
    if sha not in enumerations:
        tree = git.tree_entries(sha)
        enumerations[sha] = None if tree is None else enumerate_test_files(tree)
    enumeration = enumerations[sha]
    if enumeration is None:
        return Undecodable(f'git could not read the tree of {sha}')
    decoded = decode_run_reasons(block.code, block.enumeration_digest, enumeration)
    if isinstance(decoded, ScheduleUnavailable):
        return Undecodable(decoded.detail)
    return FileReasons(decoded)


@dataclass(frozen=True)
class ResolvedFile:
    """The test file a test resolved to, and its run reason."""

    path: str
    code: FileRunCode


@dataclass(frozen=True)
class NoFileForTest:
    """The block names none of the files the test could be in."""

    candidates: tuple[str, ...]


def file_of(ref: TestRef, reasons: FileReasons) -> ResolvedFile | NoFileForTest:
    """The file *ref* is in, resolved as the keying resolves it, and that file's run reason."""
    candidates = tuple(test_file_of(nodeid) for nodeid in PytestNode(ref.module, ref.test).repo_nodeids)
    found = next((candidate for candidate in candidates if candidate in reasons.files), None)
    return NoFileForTest(candidates) if found is None else ResolvedFile(found, reasons.files[found])
