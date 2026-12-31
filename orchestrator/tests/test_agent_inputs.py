"""The files an attempt starts from, captured once (plans/remote-agent-workers-prd.md §3)."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest

from orchestrator.agent_inputs import AttemptInputs, InputsUnusable, capture_inputs
from orchestrator.agent_protocol import InputEntry, InputKind, InputManifest, TransportPolicy
from orchestrator.artifacts import TaskArtifacts

_PLAN, _ITERATIONS = b'{"steps": ["one"]}', b'{"n": 1}\n{"n": 2}\n'
_POLICY = TransportPolicy()
_BOTH = frozenset(InputKind)


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    """A dispatched task's artifacts, whose files are in the task's root and not in its lane's."""
    held = TaskArtifacts.for_task(tmp_path / 'worktrees' / 'lane-7', '42')
    held.task_root.mkdir(parents=True)
    held.artifact_path('plan.json').write_bytes(_PLAN)
    held.artifact_path('iterations.jsonl').write_bytes(_ITERATIONS)
    return held


def _named(inputs: AttemptInputs) -> dict[InputKind, bytes]:
    return {entry.kind: inputs.objects[entry.sha256] for entry in inputs.manifest.entries}


def test_each_requested_file_is_named_with_its_size_and_digest(artifacts: TaskArtifacts) -> None:
    inputs = capture_inputs(artifacts, _BOTH, _POLICY)

    assert _named(inputs) == {InputKind.PLAN: _PLAN, InputKind.ITERATIONS: _ITERATIONS}
    for entry in inputs.manifest.entries:
        data = inputs.objects[entry.sha256]
        assert (entry.size, entry.sha256) == (len(data), hashlib.sha256(data).hexdigest())
    assert len(inputs.objects) == 2


def test_equal_files_give_an_equal_digest_in_whatever_order_they_are_asked_for(artifacts: TaskArtifacts) -> None:
    kinds = list(InputKind)

    digests = {
        capture_inputs(artifacts, asked, _POLICY).manifest.content_digest() for asked in (kinds, kinds[::-1])}

    assert len(digests) == 1


def test_a_file_that_is_not_there_is_left_out(artifacts: TaskArtifacts) -> None:
    artifacts.artifact_path('iterations.jsonl').unlink()

    assert _named(capture_inputs(artifacts, _BOTH, _POLICY)) == {InputKind.PLAN: _PLAN}


def test_a_file_nobody_asked_for_is_never_read(artifacts: TaskArtifacts) -> None:
    iterations = artifacts.artifact_path('iterations.jsonl')
    iterations.unlink()
    iterations.mkdir()  # Reading it would be refused.

    assert _named(capture_inputs(artifacts, {InputKind.PLAN}, _POLICY)) == {InputKind.PLAN: _PLAN}


def test_a_later_edit_changes_nothing_that_was_captured(artifacts: TaskArtifacts) -> None:
    inputs = capture_inputs(artifacts, _BOTH, _POLICY)
    digest = inputs.manifest.content_digest()

    artifacts.artifact_path('plan.json').write_bytes(b'{"steps": []}')

    assert _named(inputs)[InputKind.PLAN] == _PLAN
    assert inputs.manifest.content_digest() == digest


@pytest.mark.parametrize(('sizes', 'named'), [
    ({'plan.json': 2**30}, 'plan.json'),
    ({'plan.json': 600, 'iterations.jsonl': 600}, 'iterations.jsonl'),
], ids=['one-file', 'together'])
def test_files_over_the_transports_limits_are_refused_by_name_unread(
    artifacts: TaskArtifacts, sizes: dict[str, int], named: str,
) -> None:
    for name, size in sizes.items():
        with artifacts.artifact_path(name).open('wb') as sparse:
            sparse.truncate(size)
    policy = TransportPolicy(max_chunk_bytes=500, max_file_bytes=1000, max_artifact_bytes=1000)

    with pytest.raises(InputsUnusable, match=named):
        capture_inputs(artifacts, _BOTH, policy)


def _link_out(plan: Path) -> None:
    outside = plan.parent.parent / 'a-secret'
    outside.write_text('a secret')
    plan.symlink_to(outside)


@pytest.mark.parametrize('replace', [_link_out, Path.mkdir, os.mkfifo], ids=['symlink', 'directory', 'fifo'])
def test_anything_but_a_regular_file_is_refused_by_name(artifacts: TaskArtifacts, replace) -> None:
    plan = artifacts.artifact_path('plan.json')
    plan.unlink()
    replace(plan)

    with pytest.raises(InputsUnusable, match='plan.json'):
        capture_inputs(artifacts, _BOTH, _POLICY)


@pytest.mark.parametrize('objects', [
    {},
    {hashlib.sha256(_PLAN).hexdigest(): _PLAN + b' '},
    {hashlib.sha256(_PLAN).hexdigest(): _PLAN, hashlib.sha256(b'').hexdigest(): b''},
], ids=['missing', 'altered', 'surplus'])
def test_inputs_always_match_their_manifest(objects: dict[str, bytes]) -> None:
    entry = InputEntry(kind=InputKind.PLAN, size=len(_PLAN), sha256=hashlib.sha256(_PLAN).hexdigest())

    with pytest.raises(ValueError):
        AttemptInputs(InputManifest(entries=(entry,)), objects)


def test_a_size_the_manifest_misstates_is_refused() -> None:
    sha256 = hashlib.sha256(_PLAN).hexdigest()
    entry = InputEntry(kind=InputKind.PLAN, size=1, sha256=sha256)

    with pytest.raises(ValueError):
        AttemptInputs(InputManifest(entries=(entry,)), {sha256: _PLAN})
