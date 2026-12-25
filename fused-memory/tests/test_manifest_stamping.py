"""Tests for fused_memory.server.manifest_stamping.stamp_capability_manifests.

Unit-level coverage for the commit_planning manifest-stamping helper (PRD γ,
plans/capability-delivered-checks-prd.md): sidecar discovery, α-loader
validation, task_id stamping, and the mechanical (grep/script only)
delivered_checks copy into producer task metadata. Uses tmp_path sidecars and
a mocked task_interceptor — no DB/backend involved (that's covered by the
commit_planning integration tests in test_task_tools.py).
"""

import asyncio
import json
import logging
import os
import subprocess
import threading
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import yaml
from _manifest_stamping_envelope import sole_sidecar_report
from shared.capability_manifest import (
    checks_digest,
    load_capability_manifest,
    mechanical_check_entries,
)
from shared.delivered_check import DeliveredCheckMeta

from fused_memory.server.manifest_stamping import (
    stamp_capability_manifests,
    stamping_action_required,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

# Hand-written rather than built from _mechanical_sidecar_yaml below: this
# fixture mixes grep + script + manual capabilities on a single label, and
# test_happy_path_stamps_file_and_copies_mechanical_checks asserts exact
# values (script args/timeout, grep pattern/paths) the helper's
# single-grep-capability shape doesn't produce.
_HAPPY_PATH_SIDECAR_YAML = """\
prd: plans/foo-prd.md
schema_version: 1
tasks:
  - label: alpha
    task_id: null
    title: Do the thing
    capabilities:
      - name: grep_check
        binding: 'grep for the marker'
        verdict: PASS
        delivered_check:
          kind: grep
          pattern: 'TODO(alpha)'
          expect: absent
          paths:
            - src/foo.py
      - name: script_check
        binding: 'run the checker script'
        verdict: PASS
        delivered_check:
          kind: script
          script: scripts/check_alpha.sh
          args: ['--strict']
          timeout_secs: 30
      - name: path_check
        binding: 'the strand test module exists'
        verdict: PASS
        delivered_check:
          kind: path
          expect: present
          paths:
            - orchestrator/tests/test_workflow_merge_gating_strand.py
      - name: manual_check
        binding: 'eyeball the UI'
        verdict: PASS
        delivered_check:
          kind: manual
          reason: 'no automated check available'
"""

# Hand-written: carries a task-level `note:` (durable provenance,
# shared.capability_manifest.ManifestTask.note) alongside a `verdict: OPEN`
# capability row that has no delivered_check (OPEN records an undecided
# binding, not a measured absence — see ManifestCapability's docstring) plus
# one ordinary mechanical grep capability. Exercises the claim
# ManifestTask's own docstring makes about this module's step-4 write-back:
# a DECLARED field (note) survives it. See
# test_round_trip_preserves_task_level_note_and_open_verdict.
_NOTE_AND_OPEN_VERDICT_SIDECAR_YAML = """\
prd: plans/note-prd.md
schema_version: 1
tasks:
  - label: gamma
    task_id: null
    title: Task carrying a note and an OPEN verdict
    note: "SPLIT 2026-08-19. The original gamma row was one task across four servers; this leaf carries fused-memory."
    capabilities:
      - name: open_check
        binding: 'decision deferred to this leaf'
        verdict: OPEN
      - name: grep_check
        binding: 'grep for the marker'
        verdict: PASS
        delivered_check:
          kind: grep
          pattern: 'TODO(gamma)'
          expect: absent
          paths:
            - src/gamma.py
"""

# Hand-written and deliberately INVALID (missing the grep check's required
# `expect` field) — not a duplicate of the helper's always-valid output, so
# not a helper candidate.
_MALFORMED_SIDECAR_YAML = """\
prd: plans/bad-prd.md
schema_version: 1
tasks:
  - label: beta
    task_id: null
    title: Broken task
    capabilities:
      - name: broken_check
        binding: 'grep for something'
        verdict: PASS
        delivered_check:
          kind: grep
          pattern: 'something'
"""


def _mechanical_sidecar_yaml(
    prd_stem: str, labels: list[str], manual_labels: list[str] | None = None
) -> str:
    """Render a valid capability-manifest sidecar YAML string for tests.

    One task entry per label in ``labels``, in order, each with
    ``task_id: null`` and a single MECHANICAL (``grep``) ``delivered_check``,
    plus one task entry per label in ``manual_labels`` (if given) with a
    single ``manual`` ``delivered_check`` instead. Every generated fixture
    parses against ``shared.capability_manifest.parse_capability_manifest``;
    an invalid one would silently divert a test that's supposed to exercise
    the containment guard / multi-sidecar tie-break / rejected-write branch
    into the already-covered malformed-sidecar branch instead.
    """
    task_blocks = []
    for label in labels:
        task_blocks.append(
            f'  - label: {label}\n'
            f'    task_id: null\n'
            f'    title: Mechanical task {label}\n'
            f'    capabilities:\n'
            f'      - name: grep_check_{label}\n'
            f"        binding: 'grep for the {label} marker'\n"
            f'        verdict: PASS\n'
            f'        delivered_check:\n'
            f'          kind: grep\n'
            f"          pattern: 'TODO({label})'\n"
            f'          expect: absent\n'
            f'          paths:\n'
            f'            - src/{label}.py\n'
        )
    for label in manual_labels or []:
        task_blocks.append(
            f'  - label: {label}\n'
            f'    task_id: null\n'
            f'    title: Manual-only task {label}\n'
            f'    capabilities:\n'
            f'      - name: manual_check_{label}\n'
            f"        binding: 'eyeball the UI'\n"
            f'        verdict: PASS\n'
            f'        delivered_check:\n'
            f'          kind: manual\n'
            f"          reason: 'no automated check available'\n"
        )
    return f'prd: plans/{prd_stem}-prd.md\nschema_version: 1\ntasks:\n' + ''.join(task_blocks)


# Built from the helper above — it's a near-duplicate of the helper's
# default one-mechanical-label shape plus one manual-only label.
# _HAPPY_PATH_SIDECAR_YAML and _MALFORMED_SIDECAR_YAML above stay
# hand-written since they aren't (see the comments there).
_MISSING_LABEL_AND_MANUAL_SIDECAR_YAML = _mechanical_sidecar_yaml(
    'bar', ['alpha'], manual_labels=['beta']
)


@pytest.mark.asyncio
async def test_no_prd_metadata_returns_none(tmp_path):
    """A batch with no prd_path/prd_task_label metadata is a complete no-op."""
    task_interceptor = AsyncMock()
    ids = ['1']
    tasks_data = [{'id': '1', 'metadata': {'files': ['a.py']}}]

    result = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    assert result is None
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_happy_path_stamps_file_and_copies_mechanical_checks(tmp_path):
    """Valid sidecar: task_id is stamped to disk; every MECHANICAL check copies
    to metadata (grep + script + path) and only manual is dropped."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'foo-prd.capability-manifest.yaml'
    sidecar_path.write_text(_HAPPY_PATH_SIDECAR_YAML, encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    ids = ['101']
    tasks_data = [
        {
            'id': '101',
            'metadata': {
                'prd_path': 'plans/foo-prd.md',
                'prd_task_label': 'alpha',
                'files': ['src/foo.py'],
            },
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
        agent_id='claude-test',
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/foo-prd.capability-manifest.yaml',
                'stamped': ['alpha'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }

    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))
    assert reloaded['tasks'][0]['label'] == 'alpha'
    assert reloaded['tasks'][0]['task_id'] == 101

    # The atomic temp+rename write leaves no stray .tmp file behind on the
    # success path either.
    leftovers = [p for p in plans_dir.iterdir() if p.name.endswith('.tmp')]
    assert leftovers == []

    task_interceptor.update_task.assert_called_once()
    call = task_interceptor.update_task.call_args
    assert call.args[0] == '101'
    assert call.args[1] == str(tmp_path)
    assert call.kwargs['agent_id'] == 'claude-test'
    assert call.kwargs['metadata_mode'] == 'merge'
    assert 'append' not in call.kwargs

    payload = json.loads(call.kwargs['metadata'])
    checks = payload['delivered_checks']
    # Deliberately updated from 2/{grep,script} when kind='path' was added
    # (task 4743): leaving them would silently assert that path checks are
    # NOT stamped, and an unstamped check is one the delta gate never sees.
    assert len(checks) == 3
    by_kind = {c['kind']: c for c in checks}
    assert set(by_kind) == {'grep', 'script', 'path'}
    assert by_kind['grep']['name'] == 'grep_check'
    assert by_kind['grep']['pattern'] == 'TODO(alpha)'
    assert by_kind['grep']['expect'] == 'absent'
    assert by_kind['grep']['paths'] == ['src/foo.py']
    assert by_kind['script']['name'] == 'script_check'
    assert by_kind['script']['script'] == 'scripts/check_alpha.sh'
    assert by_kind['script']['args'] == ['--strict']
    assert by_kind['script']['timeout_secs'] == 30
    assert by_kind['path']['name'] == 'path_check'
    assert by_kind['path']['expect'] == 'present'
    assert by_kind['path']['paths'] == [
        'orchestrator/tests/test_workflow_merge_gating_strand.py'
    ]


@pytest.mark.asyncio
async def test_round_trip_preserves_task_level_note_and_open_verdict(tmp_path):
    """Task 4489 (follow-up from 4471, ticket tkt_0RSNVJT1ZNWKS5Y7BM5F7A2QAD):
    the round-trip counterpart to shared's LOAD-only
    TestLoader::test_load_sidecar_with_task_level_note. ManifestTask's
    docstring claims a DECLARED `note` field survives this module's step-4
    write-back — that claim can only be asserted here, on the stamping
    side, since shared/ has no write path of its own. Stamp
    a sidecar carrying a task-level `note:` and a `verdict: OPEN` capability
    row through the real helper and confirm both survive byte-for-byte
    (as decoded values) in the rewritten file, unstamped fields included.
    """
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'note-prd.capability-manifest.yaml'
    sidecar_path.write_text(_NOTE_AND_OPEN_VERDICT_SIDECAR_YAML, encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    ids = ['401']
    tasks_data = [
        {
            'id': '401',
            'metadata': {
                'prd_path': 'plans/note-prd.md',
                'prd_task_label': 'gamma',
            },
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
        agent_id='claude-test',
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/note-prd.capability-manifest.yaml',
                'stamped': ['gamma'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }

    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))

    # Whole-document equality against the fixture (task_id patched from
    # null to the stamped value) is both shorter and strictly stronger than
    # spot-checking individual leaves: it also covers doc-level keys (prd,
    # schema_version), the task's title, and the grep row's full
    # delivered_check body, none of which a narrower per-field check would
    # re-read after the rewrite.
    expected = yaml.safe_load(_NOTE_AND_OPEN_VERDICT_SIDECAR_YAML)
    expected['tasks'][0]['task_id'] = 401
    assert reloaded == expected

    # Named check for the specific claim this test exists to verify: the
    # task-level `note:` survives the write-back verbatim.
    # Subsumed by the whole-document equality above; kept as documentation
    # of intent, derived from the parsed fixture rather than retyped so it
    # can't silently desync from it.
    assert reloaded['tasks'][0]['note'] == expected['tasks'][0]['note']

    # An OPEN row has no delivered_check, so only the sibling grep check
    # copies into metadata.delivered_checks — mirrors
    # test_happy_path_stamps_file_and_copies_mechanical_checks's manual-check
    # exclusion, one row over.
    task_interceptor.update_task.assert_called_once()
    call = task_interceptor.update_task.call_args
    assert call.args[0] == '401'
    payload = json.loads(call.kwargs['metadata'])
    checks = payload['delivered_checks']
    assert len(checks) == 1
    assert checks[0]['name'] == 'grep_check'
    assert checks[0]['kind'] == 'grep'


@pytest.mark.asyncio
async def test_stamp_preserves_sidecar_header_comment(tmp_path):
    """A stamp rewrites only the bound label's task_id value: the header
    comment block, inline comments and every other byte survive on disk."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'eval-framework-revival-prd.capability-manifest.yaml'
    original = '# Machine-readable sidecar; task_id stamped by commit_planning.\n' + (
        _mechanical_sidecar_yaml('eval-framework-revival', ['π', 'ρ'])
        .replace('  - label: π\n', '  - label: π  # the paired-edit task\n')
        .replace('    title: Mechanical task ρ\n', '    title: Mechanical task ρ  # not yet decomposed\n')
    )
    sidecar_path.write_bytes(original.encode('utf-8'))

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=['2861'],
        tasks_data=[
            {
                'id': '2861',
                'metadata': {
                    'prd_path': 'plans/eval-framework-revival-prd.md',
                    'prd_task_label': 'π',
                },
            },
        ],
        task_interceptor=task_interceptor,
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/eval-framework-revival-prd.capability-manifest.yaml',
                'stamped': ['π'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }
    expected = original.replace(
        '  - label: π  # the paired-edit task\n    task_id: null\n',
        '  - label: π  # the paired-edit task\n    task_id: 2861\n',
    )
    assert sidecar_path.read_bytes() == expected.encode('utf-8')


@pytest.mark.asyncio
async def test_stamp_keeps_signal_leaves_byte_for_byte(tmp_path):
    """Boundary row 5 of plans/dashboard-prd-lanes-prd.md: ``signal_leaves`` survives the stamp."""
    prd_key = 'plans/signal-prd.md'
    sidecar_relpath = 'plans/signal-prd.capability-manifest.yaml'
    original = _mechanical_sidecar_yaml('signal', ['α', 'ζ']).replace(
        'schema_version: 1\n',
        "schema_version: 1\nsignal_leaves:  # the PRD's integration gate\n- ζ\n",
        1,
    )
    on_disk = tmp_path / sidecar_relpath
    on_disk.parent.mkdir(parents=True)
    on_disk.write_bytes(original.encode('utf-8'))

    report, _interceptor = await _stamp_batch(
        tmp_path,
        [
            ('701', {'prd_path': prd_key, 'prd_task_label': 'α'}),
            ('702', {'prd_path': prd_key, 'prd_task_label': 'ζ'}),
        ],
    )

    assert report == {
        'sidecars': [
            {
                'path': sidecar_relpath,
                'stamped': ['α', 'ζ'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }
    expected = original.replace(
        '  - label: α\n    task_id: null\n', '  - label: α\n    task_id: 701\n'
    ).replace('  - label: ζ\n    task_id: null\n', '  - label: ζ\n    task_id: 702\n')
    assert on_disk.read_bytes() == expected.encode('utf-8')
    doc = load_capability_manifest(on_disk)
    assert doc.signal_leaves == ['ζ']
    assert {task.label: task.task_id for task in doc.tasks} == {'α': 701, 'ζ': 702}


def _externally_produced(sidecar_yaml, label, external_task_id='reify:5613'):
    """*sidecar_yaml* with *label*'s block bound to a producer in another project."""
    unbound = f'  - label: {label}\n    task_id: null\n'
    assert unbound in sidecar_yaml
    return sidecar_yaml.replace(
        unbound, f'  - label: {label}\n    external_task_id: {external_task_id}\n'
    )


@pytest.mark.asyncio
async def test_external_producer_label_is_reported_and_its_siblings_still_stamp(tmp_path):
    """A batch label naming a block another project produces is never stamped
    (a block cannot bind both task_id and external_task_id); it is reported in
    its own bucket, and the batch's other labels still stamp and copy checks."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'ext-prd.capability-manifest.yaml'
    original = _externally_produced(_mechanical_sidecar_yaml('ext', ['far', 'near']), 'far')
    sidecar_path.write_bytes(original.encode('utf-8'))

    report, task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('601', {'prd_path': 'plans/ext-prd.md', 'prd_task_label': 'far'}),
            ('602', {'prd_path': 'plans/ext-prd.md', 'prd_task_label': 'near'}),
        ],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/ext-prd.capability-manifest.yaml',
                'stamped': ['near'],
                'missing_labels': [],
                'errors': [],
                'external_labels': [
                    {'task_id': '601', 'label': 'far', 'external_task_id': 'reify:5613'},
                ],
            },
        ],
        'errors': [],
    }
    expected = original.replace(
        '  - label: near\n    task_id: null\n', '  - label: near\n    task_id: 602\n'
    )
    assert sidecar_path.read_bytes() == expected.encode('utf-8')
    task_interceptor.update_task.assert_called_once()
    call = task_interceptor.update_task.call_args
    assert call.args[0] == '602'
    copied = json.loads(call.kwargs['metadata'])['delivered_checks']
    assert [check['name'] for check in copied] == ['grep_check_near']


@pytest.mark.asyncio
async def test_sidecar_missing_on_disk_is_reported_not_found(tmp_path):
    """prd_path/prd_task_label are present but the derived sidecar file doesn't exist."""
    task_interceptor = AsyncMock()
    ids = ['1']
    tasks_data = [
        {
            'id': '1',
            'metadata': {
                'prd_path': 'plans/foo-prd.md',
                'prd_task_label': 'alpha',
            },
        },
    ]

    result = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    assert result == {
        'sidecars': [],
        'errors': [],
        'sidecar_not_found': {
            'root': str(tmp_path.resolve()),
            'paths': ['plans/foo-prd.capability-manifest.yaml'],
        },
    }
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_malformed_sidecar_is_fail_soft(tmp_path):
    """A sidecar that fails α validation never raises; nothing is stamped or written."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'bad-prd.capability-manifest.yaml'
    sidecar_path.write_text(_MALFORMED_SIDECAR_YAML, encoding='utf-8')

    task_interceptor = AsyncMock()
    ids = ['202']
    tasks_data = [
        {
            'id': '202',
            'metadata': {
                'prd_path': 'plans/bad-prd.md',
                'prd_task_label': 'beta',
            },
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    sidecar_report = sole_sidecar_report(report)
    assert sidecar_report['path'] == 'plans/bad-prd.capability-manifest.yaml'
    assert sidecar_report['stamped'] == []
    assert len(sidecar_report['errors']) == 1
    assert 'expect' in sidecar_report['errors'][0]

    # The sidecar on disk is byte-identical — no partial task_id stamp.
    assert sidecar_path.read_text(encoding='utf-8') == _MALFORMED_SIDECAR_YAML
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_missing_label_and_manual_only(tmp_path):
    """A batch label absent from the sidecar is reported; a manual-only label
    still gets its task_id stamped but writes no metadata."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'bar-prd.capability-manifest.yaml'
    sidecar_path.write_text(_MISSING_LABEL_AND_MANUAL_SIDECAR_YAML, encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    ids = ['301', '302', '303']
    tasks_data = [
        {
            'id': '301',
            'metadata': {'prd_path': 'plans/bar-prd.md', 'prd_task_label': 'alpha'},
        },
        {
            'id': '302',
            'metadata': {'prd_path': 'plans/bar-prd.md', 'prd_task_label': 'beta'},
        },
        {
            'id': '303',
            'metadata': {'prd_path': 'plans/bar-prd.md', 'prd_task_label': 'zeta'},
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/bar-prd.capability-manifest.yaml',
                'stamped': ['alpha', 'beta'],
                'missing_labels': ['zeta'],
                'errors': [],
            },
        ],
        'errors': [],
    }

    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))
    by_label = {t['label']: t['task_id'] for t in reloaded['tasks']}
    assert by_label == {'alpha': 301, 'beta': 302}

    task_interceptor.update_task.assert_called_once()
    call = task_interceptor.update_task.call_args
    assert call.args[0] == '301'


@pytest.mark.asyncio
@pytest.mark.skipif(os.geteuid() == 0, reason='root ignores directory write permission')
async def test_write_failure_mid_stamp_leaves_original_sidecar_intact(tmp_path):
    """A real write failure must never corrupt the tracked sidecar.

    The sidecar's directory is made read+execute only, so the read still
    succeeds but the atomic write-back cannot create its temp sibling. The
    original file is left byte-identical and parseable, nothing else appears
    in the directory, and no delivered_checks are copied for a stamp that
    never landed."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'foo-prd.capability-manifest.yaml'
    sidecar_path.write_text(_HAPPY_PATH_SIDECAR_YAML, encoding='utf-8')

    task_interceptor = AsyncMock()
    ids = ['101']
    tasks_data = [
        {
            'id': '101',
            'metadata': {
                'prd_path': 'plans/foo-prd.md',
                'prd_task_label': 'alpha',
                'files': ['src/foo.py'],
            },
        },
    ]

    plans_dir.chmod(0o555)
    try:
        report = await stamp_capability_manifests(
            project_root=str(tmp_path),
            ids=ids,
            tasks_data=tasks_data,
            task_interceptor=task_interceptor,
        )
        leftovers = sorted(p.name for p in plans_dir.iterdir())
    finally:
        plans_dir.chmod(0o755)

    sidecar_report = sole_sidecar_report(report)
    assert sidecar_report['stamped'] == []
    assert len(sidecar_report['errors']) == 1
    assert 'failed to stamp/write' in sidecar_report['errors'][0]

    # Original sidecar is untouched and still parseable.
    assert sidecar_path.read_text(encoding='utf-8') == _HAPPY_PATH_SIDECAR_YAML
    yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))

    # No stray .tmp sibling (nor anything else) left beside the sidecar.
    assert leftovers == [sidecar_path.name]

    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_concurrent_stamps_of_one_sidecar_both_land(tmp_path, monkeypatch):
    """Two commit_planning batches stamping DIFFERENT labels of the SAME
    sidecar concurrently must both land: neither read-modify-write may
    overwrite the other's stamp with a stale copy of the file.

    The race is forced, not hoped for: the first read of the sidecar holds
    its thread until a second read has completed, or until a grace period
    shows no second read can start. Unserialized, both batches then stamp
    the original text and the second write discards the first stamp."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'race-prd.capability-manifest.yaml'
    sidecar_path.write_text(_mechanical_sidecar_yaml('race', ['alpha', 'beta']), encoding='utf-8')

    real_read_bytes = Path.read_bytes
    sidecar_reads = 0
    sidecar_reads_lock = threading.Lock()
    second_read_done = threading.Event()

    def read_bytes_holding_the_first_reader(path):
        nonlocal sidecar_reads
        if path.name != sidecar_path.name:
            return real_read_bytes(path)
        with sidecar_reads_lock:
            sidecar_reads += 1
            is_first_read = sidecar_reads == 1
        data = real_read_bytes(path)
        if is_first_read:
            second_read_done.wait(timeout=1.0)
        else:
            second_read_done.set()
        return data

    monkeypatch.setattr(Path, 'read_bytes', read_bytes_holding_the_first_reader)
    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})

    def _batch(task_id: str, label: str) -> list[dict]:
        return [
            {
                'id': task_id,
                'metadata': {'prd_path': 'plans/race-prd.md', 'prd_task_label': label},
            },
        ]

    report_alpha, report_beta = await asyncio.gather(
        stamp_capability_manifests(
            project_root=str(tmp_path),
            ids=['501'],
            tasks_data=_batch('501', 'alpha'),
            task_interceptor=task_interceptor,
        ),
        stamp_capability_manifests(
            project_root=str(tmp_path),
            ids=['502'],
            tasks_data=_batch('502', 'beta'),
            task_interceptor=task_interceptor,
        ),
    )

    assert sidecar_reads == 2
    assert sole_sidecar_report(report_alpha)['stamped'] == ['alpha']
    assert sole_sidecar_report(report_alpha)['errors'] == []
    assert sole_sidecar_report(report_beta)['stamped'] == ['beta']
    assert sole_sidecar_report(report_beta)['errors'] == []

    reloaded = yaml.safe_load(real_read_bytes(sidecar_path))
    by_label = {t['label']: t['task_id'] for t in reloaded['tasks']}
    assert by_label == {'alpha': 501, 'beta': 502}


@pytest.mark.asyncio
@pytest.mark.parametrize('traversal_style', ['relative_dotdot', 'absolute'])
async def test_containment_refuses_traversal_prd_path(tmp_path, caplog, traversal_style):
    """A derived sidecar path that resolves outside the sidecar root must be
    refused by the containment guard — both a relative '../' escape and an
    absolute prd_path reach the guard (via different pathlib routes) and
    must both be blocked. With no safe candidate surviving, the call
    returns None (the documented no-sidecar no-op contract), the escaping
    file is never read or written, and the ONLY observable is a server-side
    WARNING log — there is no report to attach the refusal to."""
    project_root = tmp_path / 'proj'
    (project_root / 'plans').mkdir(parents=True)
    outside_dir = tmp_path / 'outside'
    outside_dir.mkdir()
    evil_path = outside_dir / 'evil-prd.capability-manifest.yaml'
    evil_text = _mechanical_sidecar_yaml('evil', ['alpha'])
    evil_path.write_text(evil_text, encoding='utf-8')

    if traversal_style == 'relative_dotdot':
        prd_path = '../outside/evil-prd.md'
    else:
        prd_path = str(outside_dir / 'evil-prd.md')

    task_interceptor = AsyncMock()
    ids = ['1']
    tasks_data = [
        {
            'id': '1',
            'metadata': {'prd_path': prd_path, 'prd_task_label': 'alpha'},
        },
    ]

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        result = await stamp_capability_manifests(
            project_root=str(project_root),
            ids=ids,
            tasks_data=tasks_data,
            task_interceptor=task_interceptor,
        )

    assert result is None
    task_interceptor.update_task.assert_not_called()

    # Load-bearing security assertion: the escaping file was never read or
    # written back.
    assert evil_path.read_text(encoding='utf-8') == evil_text

    warning_records = [
        r
        for r in caplog.records
        if r.levelname == 'WARNING' and r.name == 'fused_memory.server.manifest_stamping'
    ]
    assert len(warning_records) == 1, (
        f'Expected exactly 1 WARNING; got {len(warning_records)}: '
        f'{[r.getMessage() for r in warning_records]}'
    )
    message = warning_records[0].getMessage()
    assert (
        'refused by shared.capability_manifest.sidecar_for (not a str, unresolvable, '
        f'or outside the sidecar root {project_root.resolve()})'
    ) in message
    assert "'task 1: " in message
    assert 'evil-prd.capability-manifest.yaml' in message


@pytest.mark.asyncio
async def test_containment_refusal_is_reported_when_a_safe_sidecar_also_exists(tmp_path):
    """The *other* half of the containment guard: when at least one in-root
    sidecar survives, there IS a report to attach the refusal to, so it
    surfaces as an entry in the envelope's batch-level errors instead of only
    a log line, while the safe sidecar's own report stays clean. Neither this
    test nor test_containment_refuses_traversal_prd_path substitutes for the
    other — they exercise the guard's two structurally distinct exits."""
    project_root = tmp_path / 'proj'
    (project_root / 'plans').mkdir(parents=True)
    outside_dir = tmp_path / 'outside'
    outside_dir.mkdir()
    evil_path = outside_dir / 'evil-prd.capability-manifest.yaml'
    evil_text = _mechanical_sidecar_yaml('evil', ['alpha'])
    evil_path.write_text(evil_text, encoding='utf-8')

    good_path = project_root / 'plans' / 'good-prd.capability-manifest.yaml'
    good_path.write_text(_mechanical_sidecar_yaml('good', ['beta']), encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    ids = ['1', '2']
    tasks_data = [
        {
            'id': '1',
            'metadata': {'prd_path': '../outside/evil-prd.md', 'prd_task_label': 'alpha'},
        },
        {
            'id': '2',
            'metadata': {'prd_path': 'plans/good-prd.md', 'prd_task_label': 'beta'},
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(project_root),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    assert report is not None
    assert report['sidecars'] == [
        {
            'path': 'plans/good-prd.capability-manifest.yaml',
            'stamped': ['beta'],
            'missing_labels': [],
            'errors': [],
        },
    ]
    assert 'sidecar_not_found' not in report

    (error_entry,) = report['errors']
    assert error_entry == (
        'prd_path(s) refused by shared.capability_manifest.sidecar_for (not a str, '
        f'unresolvable, or outside the sidecar root {project_root.resolve()}): '
        'task 1: ../outside/evil-prd.capability-manifest.yaml'
    )

    # The escaping file was never read or written back...
    assert evil_path.read_text(encoding='utf-8') == evil_text
    # ...while the safe sidecar was stamped.
    reloaded = yaml.safe_load(good_path.read_text(encoding='utf-8'))
    assert reloaded['tasks'][0]['task_id'] == 2

    # The escaping task's label was excluded from label_to_task_id
    # entirely, not merely skipped at write time.
    task_interceptor.update_task.assert_called_once()
    assert task_interceptor.update_task.call_args.args[0] == '2'


@pytest.mark.asyncio
async def test_batch_spanning_two_prds_stamps_both_sidecars(tmp_path):
    """A batch whose tasks derive two distinct sidecars stamps BOTH, copies
    each label's checks to its own producer, and reports one per-sidecar
    report per sidecar in rel-path order, not batch order. The batch here
    deliberately lists the lexicographically-LAST sidecar first — if it
    listed them in lexicographic order, the test would pass on insertion
    order alone and would not pin the report order at all."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    alpha_path = plans_dir / 'alpha-prd.capability-manifest.yaml'
    alpha_text = _mechanical_sidecar_yaml('alpha', ['alabel'])
    alpha_path.write_text(alpha_text, encoding='utf-8')
    zeta_path = plans_dir / 'zeta-prd.capability-manifest.yaml'
    zeta_text = _mechanical_sidecar_yaml('zeta', ['zlabel'])
    zeta_path.write_text(zeta_text, encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    # Batch order is REVERSED vs lexicographic order: zeta first, alpha second.
    ids = ['9', '8']
    tasks_data = [
        {
            'id': '9',
            'metadata': {'prd_path': 'plans/zeta-prd.md', 'prd_task_label': 'zlabel'},
        },
        {
            'id': '8',
            'metadata': {'prd_path': 'plans/alpha-prd.md', 'prd_task_label': 'alabel'},
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/alpha-prd.capability-manifest.yaml',
                'stamped': ['alabel'],
                'missing_labels': [],
                'errors': [],
            },
            {
                'path': 'plans/zeta-prd.capability-manifest.yaml',
                'stamped': ['zlabel'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }
    assert 'multiple capability-manifest sidecars' not in json.dumps(report)

    for path, text, label, task_id in (
        (alpha_path, alpha_text, 'alabel', 8),
        (zeta_path, zeta_text, 'zlabel', 9),
    ):
        expected = text.replace(
            f'  - label: {label}\n    task_id: null\n',
            f'  - label: {label}\n    task_id: {task_id}\n',
        )
        assert expected != text
        assert path.read_bytes() == expected.encode('utf-8')

    assert task_interceptor.update_task.call_count == 2
    copied_names = {
        call.args[0]: [
            check['name'] for check in json.loads(call.kwargs['metadata'])['delivered_checks']
        ]
        for call in task_interceptor.update_task.call_args_list
    }
    assert copied_names == {'8': ['grep_check_alabel'], '9': ['grep_check_zlabel']}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'rejection_resp',
    [
        {'success': False, 'error': 'status_via_update_task', 'task_id': '2'},
        {'error': 'backlog exceeded', 'error_type': 'ReconciliationBacklogExceeded'},
        {},
    ],
    ids=['write_authority', 'backlog_no_success_key', 'bare_empty_dict'],
)
async def test_rejected_update_task_write_is_recorded_not_silently_dropped(
    tmp_path, caplog, rejection_resp
):
    """The interceptor_write_succeeded(resp) rejection branch (the last
    check in `_stamp_capability_manifests_impl` step 5's per-label loop),
    parametrized over the three rejection shapes documented in
    `interceptor_write_succeeded`'s own docstring in
    `fused_memory.middleware.task_interceptor` — each defeats a different
    clause of its boolean expression: the write-authority shape defeats
    `resp.get('success', True)`, the no-success-key backlog shape defeats
    `not resp.get('error')`, and the bare {} defeats `bool(resp)`. A
    rejected write must be recorded loudly, not silently dropped — but it
    must NOT roll back the sidecar stamp already committed to disk (that
    asymmetry is itself worth pinning: the two writes — sidecar stamp,
    task metadata — can diverge)."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'good-prd.capability-manifest.yaml'
    sidecar_path.write_text(_mechanical_sidecar_yaml('good', ['beta']), encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value=rejection_resp)
    ids = ['2']
    tasks_data = [
        {
            'id': '2',
            'metadata': {'prd_path': 'plans/good-prd.md', 'prd_task_label': 'beta'},
        },
    ]

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        report = await stamp_capability_manifests(
            project_root=str(tmp_path),
            ids=ids,
            tasks_data=tasks_data,
            task_interceptor=task_interceptor,
        )

    sidecar_report = sole_sidecar_report(report)
    assert sidecar_report['path'] == 'plans/good-prd.capability-manifest.yaml'
    # The rejection must NOT retroactively empty stamped.
    assert sidecar_report['stamped'] == ['beta']
    assert sidecar_report['missing_labels'] == []

    # A rejected metadata write does NOT roll back the already-committed
    # sidecar stamp.
    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))
    assert reloaded['tasks'][0]['task_id'] == 2

    assert len(sidecar_report['errors']) == 1
    error_entry = sidecar_report['errors'][0]
    assert 'update_task rejected delivered_checks write' in error_entry
    assert "'beta'" in error_entry
    assert 'task 2' in error_entry

    warning_records = [
        r
        for r in caplog.records
        if r.levelname == 'WARNING' and r.name == 'fused_memory.server.manifest_stamping'
    ]
    assert any('rejected delivered_checks write' in r.getMessage() for r in warning_records)


@pytest.mark.asyncio
async def test_rejected_write_does_not_block_sibling_labels(tmp_path):
    """A rejection is per-label and must not abort the remaining
    `for task in doc.tasks` iterations. The rejection branch is the last
    statement in the loop body, so continuation holds by construction today
    — which is exactly why an accidental `return report` / `break` added
    there would go unnoticed without this test. Complements step-4 (which
    pins that a rejection is *recorded*) by pinning that it is
    *contained*."""
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    sidecar_path = plans_dir / 'multi-prd.capability-manifest.yaml'
    sidecar_path.write_text(
        _mechanical_sidecar_yaml('multi', ['first', 'second']), encoding='utf-8'
    )

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(
        side_effect=[
            {'success': False, 'error': 'status_via_update_task', 'task_id': '11'},
            {'success': True},
        ]
    )
    ids = ['11', '12']
    tasks_data = [
        {
            'id': '11',
            'metadata': {'prd_path': 'plans/multi-prd.md', 'prd_task_label': 'first'},
        },
        {
            'id': '12',
            'metadata': {'prd_path': 'plans/multi-prd.md', 'prd_task_label': 'second'},
        },
    ]

    report = await stamp_capability_manifests(
        project_root=str(tmp_path),
        ids=ids,
        tasks_data=tasks_data,
        task_interceptor=task_interceptor,
    )

    # The second label was still attempted after the first was rejected.
    assert task_interceptor.update_task.call_count == 2
    assert [
        c.args[0] for c in task_interceptor.update_task.call_args_list
    ] == ['11', '12']

    sidecar_report = sole_sidecar_report(report)
    assert sidecar_report['stamped'] == ['first', 'second']
    assert sidecar_report['missing_labels'] == []

    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))
    by_label = {t['label']: t['task_id'] for t in reloaded['tasks']}
    assert by_label == {'first': 11, 'second': 12}

    # The successful sibling must not be tarred by its neighbour's failure.
    assert len(sidecar_report['errors']) == 1
    assert 'first' in sidecar_report['errors'][0]
    assert 'second' not in sidecar_report['errors'][0]


# ---------------------------------------------------------------------------
# Delivered-check POLARITY: the stamper's REFUSE-TO-COPY path
# (task 3500, step-15 RED / step-16 GREEN)
#
# Same lint as commit_planning's gate, OPPOSITE contract. commit_planning is a
# synchronous gate whose caller is a live agent that can repair a descriptor
# and re-commit, so it REJECTS the batch. This helper is contractually
# never-raising and must not block the status flip that called it, so the
# worst it may do is REFUSE TO COPY the offending check — leaving a dependent
# ungated (the pre-gate status quo) rather than blocked forever (the wedge
# this task exists to prevent).
# ---------------------------------------------------------------------------

#: Committed into the polarity fixture tree, so an `expect=present` grep for
#: it is already green at the authoring tree -> vacuous_present.
_POL_LANDED = 'LandedSymbol'
#: Never committed, so an `expect=present` grep for it is the healthy
#: forward-looking shape the gate must leave alone.
_POL_FUTURE = 'FutureSymbol'
#: Committed into BOTH fixture files, so an `expect=absent` grep for it is
#: healthy under the 2x2 but over-broad for a task owning only the seed.
_POL_WIDE = 'WidelyUsedSymbol'
_POL_SEED_REL = 'src/seeded.py'
_POL_OTHER_REL = 'src/other.py'

# NOTE every pattern above is a bare identifier. `git grep -E` is POSIX
# EXTENDED regex, so the neighbouring fixtures' 'TODO(alpha)' pattern actually
# searches for the literal `TODOalpha` — a capture group, not parentheses.
# A polarity fixture whose pattern did that would silently test the wrong cell.


def _polarity_git_repo(root):
    """git init *root* and commit the two-file polarity seed tree."""
    root.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ['git', 'init', '-b', 'main', str(root)],
        check=True, capture_output=True, text=True,
    )
    for args in (
        ('config', 'user.email', 'polarity-test@example.com'),
        ('config', 'user.name', 'Polarity Test'),
    ):
        subprocess.run(
            ['git', '-C', str(root), *args], check=True, capture_output=True, text=True,
        )
    seed = root / _POL_SEED_REL
    seed.parent.mkdir(parents=True, exist_ok=True)
    seed.write_text(
        f'class {_POL_LANDED}:\n    pass\n\n{_POL_WIDE} = 1\n', encoding='utf-8',
    )
    (root / _POL_OTHER_REL).write_text(f'use({_POL_WIDE})\n', encoding='utf-8')
    subprocess.run(
        ['git', '-C', str(root), 'add', _POL_SEED_REL, _POL_OTHER_REL],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        ['git', '-C', str(root), 'commit', '-m', 'seed the authoring tree'],
        check=True, capture_output=True, text=True,
    )
    return root


def _polarity_sidecar_yaml(prd_stem, label, checks):
    """Render a sidecar whose single *label* declares *checks*.

    *checks* is a list of ``(name, pattern, expect, paths)`` tuples; ``paths``
    may be ``None`` to omit the key (a whole-tree grep).
    """
    blocks = []
    for name, pattern, expect, paths in checks:
        block = (
            f'      - name: {name}\n'
            f"        binding: 'polarity fixture {name}'\n"
            f'        verdict: PASS\n'
            f'        delivered_check:\n'
            f'          kind: grep\n'
            f"          pattern: '{pattern}'\n"
            f'          expect: {expect}\n'
        )
        if paths:
            block += '          paths:\n' + ''.join(f'            - {p}\n' for p in paths)
        blocks.append(block)
    return (
        f'prd: plans/{prd_stem}-prd.md\n'
        f'schema_version: 1\n'
        f'tasks:\n'
        f'  - label: {label}\n'
        f'    task_id: null\n'
        f'    title: Polarity fixture {label}\n'
        f'    capabilities:\n' + ''.join(blocks)
    )


async def _stamp_polarity(root, sidecar_yaml, *, prd_stem, label, files, task_id='401'):
    """Write the sidecar, run the stamper against *root*, and return
    (the sole sidecar report, interceptor, sidecar path)."""
    plans_dir = root / 'plans'
    plans_dir.mkdir(parents=True, exist_ok=True)
    sidecar_path = plans_dir / f'{prd_stem}-prd.capability-manifest.yaml'
    sidecar_path.write_text(sidecar_yaml, encoding='utf-8')

    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    report = await stamp_capability_manifests(
        project_root=str(root),
        ids=[task_id],
        tasks_data=[
            {
                'id': task_id,
                'metadata': {
                    'prd_path': f'plans/{prd_stem}-prd.md',
                    'prd_task_label': label,
                    'files': files,
                },
            },
        ],
        task_interceptor=task_interceptor,
    )
    # The sidecar exists and carries the label, so the stamper always returns
    # an envelope holding exactly this sidecar's report. Unwrapping it once
    # keeps every caller's subscript legible, and turns a regression to the
    # None no-op path into a named failure rather than a TypeError.
    return sole_sidecar_report(report), task_interceptor, sidecar_path


def _copied_checks(task_interceptor):
    call = task_interceptor.update_task.call_args
    return json.loads(call.kwargs['metadata'])['delivered_checks']


@pytest.mark.asyncio
async def test_stamper_refuses_vacuous_check_but_copies_the_clean_sibling(tmp_path):
    """A label mixing one vacuous and one clean check copies ONLY the clean one.

    Refusal is per CHECK, not per label: dropping the whole label would strip
    a sound gate along with the unsound one.
    """
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, sidecar_path = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('mix', 'alpha', [
            ('vacuous_grep', _POL_LANDED, 'present', [_POL_SEED_REL]),
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='mix', label='alpha', files=[_POL_SEED_REL],
    )

    interceptor.update_task.assert_called_once()
    copied = _copied_checks(interceptor)
    assert [c['name'] for c in copied] == ['clean_grep']

    # (b) The refusal is named loudly, with enough to act on.
    joined = ' '.join(report['errors'])
    assert 'plans/mix-prd.capability-manifest.yaml' in joined
    assert 'alpha' in joined
    assert 'vacuous_grep' in joined
    assert 'vacuous_present' in joined

    # (c) A refused check NEVER rolls back the task_id stamp step 4 already
    # committed to disk.
    assert report['stamped'] == ['alpha']
    reloaded = yaml.safe_load(sidecar_path.read_text(encoding='utf-8'))
    assert reloaded['tasks'][0]['task_id'] == 401


@pytest.mark.asyncio
async def test_stamper_all_refused_label_calls_no_update_task(tmp_path):
    """When a label's ONLY check is refused, update_task is not called at all."""
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('solo', 'alpha', [
            ('only_grep', _POL_LANDED, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='solo', label='alpha', files=[_POL_SEED_REL],
    )

    # No write at all, so no delivered_checks_stamp either (task 5489).
    interceptor.update_task.assert_not_called()
    assert report['stamped'] == ['alpha']
    joined = ' '.join(report['errors'])
    assert 'only_grep' in joined
    assert 'vacuous_present' in joined


@pytest.mark.asyncio
async def test_stamper_warn_tier_check_is_copied_and_reported(tmp_path):
    """A warn-tier check IS copied and surfaces under polarity_warnings."""
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('warned', 'alpha', [
            # Whole-tree expect=absent: healthy under the 2x2 (it still
            # matches, so it can go green) but also matches src/other.py,
            # which this task does not declare.
            ('wide_grep', _POL_WIDE, 'absent', None),
        ]),
        prd_stem='warned', label='alpha', files=[_POL_SEED_REL],
    )

    interceptor.update_task.assert_called_once()
    assert [c['name'] for c in _copied_checks(interceptor)] == ['wide_grep']
    assert report['errors'] == []
    warnings = report.get('polarity_warnings')
    assert warnings, f'an over-broad absent check must be reported, got {report!r}'
    assert [(w['name'], w['code'], w['severity']) for w in warnings] == [
        ('wide_grep', 'absent_overbroad', 'warn'),
    ]


@pytest.mark.asyncio
async def test_stamper_clean_sidecar_report_has_no_polarity_warnings_key(tmp_path):
    """A fully clean sidecar's report keeps its exact 4-key shape.

    Protects the exact-dict-equality assertions on this report, e.g.
    ``fused-memory/tests/test_manifest_stamping.py::test_happy_path_stamps_file_and_copies_mechanical_checks``,
    ``fused-memory/tests/test_delivered_checks_e2e.py::_verify_row1_stamp`` and
    ``fused-memory/tests/test_task_tools.py::test_commit_planning_stamps_manifest_and_copies_delivered_checks``.
    """
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('clean', 'alpha', [
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='clean', label='alpha', files=[_POL_SEED_REL],
    )

    assert report == {
        'path': 'plans/clean-prd.capability-manifest.yaml',
        'stamped': ['alpha'],
        'missing_labels': [],
        'errors': [],
    }
    assert [c['name'] for c in _copied_checks(interceptor)] == ['clean_grep']


@pytest.mark.asyncio
async def test_stamper_non_git_root_copies_everything_and_logs(tmp_path, caplog):
    """Infra fail-open: an unevaluable check is still copied, and reported.

    The lint cannot reach a verdict on a non-git root. Refusing to copy would
    convert an availability failure into the very wedge this gate prevents, so
    every check is copied — but the failure is recorded at WARNING rather than
    passed over in silence.

    The report itself keeps its 4-key shape: an errored disposition on a
    non-git root is the DEFAULT state of every pre-existing fixture in this
    file, so routing it into `errors`/`polarity_warnings` would break the five
    exact-dict assertions decision 7 exists to protect (filed as esc-3500-2).
    """
    root = tmp_path / 'proj'  # deliberately NOT a git repo
    with caplog.at_level(logging.WARNING):
        report, interceptor, _ = await _stamp_polarity(
            root,
            _polarity_sidecar_yaml('nogit', 'alpha', [
                ('unevaluable_grep', _POL_LANDED, 'present', [_POL_SEED_REL]),
            ]),
            prd_stem='nogit', label='alpha', files=[_POL_SEED_REL],
        )

    interceptor.update_task.assert_called_once()
    assert [c['name'] for c in _copied_checks(interceptor)] == ['unevaluable_grep']
    assert report == {
        'path': 'plans/nogit-prd.capability-manifest.yaml',
        'stamped': ['alpha'],
        'missing_labels': [],
        'errors': [],
    }
    polarity_warnings = [
        r for r in caplog.records
        if r.levelname == 'WARNING' and 'unevaluable_grep' in r.getMessage()
    ]
    assert polarity_warnings, (
        'an unevaluable check must be loudly recorded, not silently passed; '
        f'got {[r.getMessage() for r in caplog.records]}'
    )


@pytest.mark.asyncio
async def test_stamper_copies_a_sidecar_premise_verbatim(tmp_path):
    """A dated premise rides the sidecar->metadata copy (task 4700).

    The absent check names a path the seed tree holds, so the polarity lint
    accepts it; the premise-less sibling's entry carries no premise key at all.
    """
    premise = {'stated': f'{_POL_SEED_REL} still exists', 'as_of': '2026-08-24'}
    sidecar = {
        'prd': 'plans/dated-prd.md',
        'schema_version': 1,
        'tasks': [{
            'label': 'alpha',
            'task_id': None,
            'title': 'Premise fixture alpha',
            'capabilities': [
                {
                    'name': 'seed_retired',
                    'binding': 'premise fixture seed_retired',
                    'verdict': 'PASS',
                    'delivered_check': {
                        'kind': 'path', 'expect': 'absent', 'paths': [_POL_SEED_REL],
                        'premise': premise,
                    },
                },
                {
                    'name': 'future_symbol',
                    'binding': 'premise fixture future_symbol',
                    'verdict': 'PASS',
                    'delivered_check': {
                        'kind': 'grep', 'pattern': _POL_FUTURE, 'expect': 'present',
                        'paths': [_POL_SEED_REL],
                    },
                },
            ],
        }],
    }
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root, yaml.safe_dump(sidecar, sort_keys=False),
        prd_stem='dated', label='alpha', files=[_POL_SEED_REL],
    )

    assert report['errors'] == []
    copied = {c['name']: c for c in _copied_checks(interceptor)}
    assert copied['seed_retired']['premise'] == premise
    assert 'premise' not in copied['future_symbol']


# ---------------------------------------------------------------------------
# A declared-filename reject is SUBSTITUTED by its prescribed kind='path'
# descriptor, re-linted, rather than dropped (task 6035 item 3).
# ---------------------------------------------------------------------------

#: Declared by the producer, absent from the polarity seed tree.
_POL_STRAND_REL = 'src/zeta_strand_module.py'
_POL_STRAND_CHECK = ('strand_cap', 'zeta_strand_module', 'present', ['src/'])


def _meta_entry(**fields):
    """A copied ``metadata.delivered_checks`` entry, as the stamper persists it."""
    return DeliveredCheckMeta.model_validate(fields).model_dump()


_STRAND_REPLACED = _meta_entry(
    name='strand_cap', kind='grep', pattern='zeta_strand_module', expect='present',
    paths=['src/'],
)
_STRAND_SUBSTITUTE = _meta_entry(
    name='strand_cap', kind='path', expect='present', paths=[_POL_STRAND_REL],
)


@pytest.mark.asyncio
async def test_stamper_substitutes_the_path_check_a_declared_filename_reject_prescribes(
    tmp_path,
):
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('subst', 'alpha', [_POL_STRAND_CHECK]),
        prd_stem='subst', label='alpha', files=[_POL_STRAND_REL],
    )

    assert _copied_checks(interceptor) == [_STRAND_SUBSTITUTE]
    assert _STRAND_SUBSTITUTE['pattern'] is None
    assert report['substitutions'] == [
        {
            'task_id': '401',
            'label': 'alpha',
            'name': 'strand_cap',
            'code': 'filename_shaped',
            'replaced': _STRAND_REPLACED,
            'substitute': _STRAND_SUBSTITUTE,
        }
    ]
    assert report['errors'] == []
    envelope = {'sidecars': [report], 'errors': []}
    [line] = [line for line in stamping_action_required(envelope) if 'strand_cap' in line]
    assert 'plans/subst-prd.capability-manifest.yaml' in line
    assert "kind='path'" in line
    assert _POL_STRAND_REL in line
    assert 'resync' in line


@pytest.mark.asyncio
async def test_stamper_drops_a_substitute_the_lint_also_rejects(tmp_path):
    """The declared file already exists at main, so its path check would be
    vacuous_present: the original is refused as before. The anchored pattern
    keeps the tree-based filename rule (a search over the whole path) quiet,
    so the declared-filename reject and its remedy are what fire."""
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('stale', 'alpha', [
            ('other_cap', '^other$', 'present', ['src/']),
        ]),
        prd_stem='stale', label='alpha', files=[_POL_OTHER_REL],
    )

    interceptor.update_task.assert_not_called()
    assert 'substitutions' not in report
    joined = ' '.join(report['errors'])
    assert 'other_cap' in joined
    assert 'filename_shaped' in joined
    assert 'vacuous_present' in joined


@pytest.mark.asyncio
async def test_stamper_copies_a_clean_sibling_alongside_a_substitution(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('both', 'alpha', [
            _POL_STRAND_CHECK,
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='both', label='alpha', files=[_POL_STRAND_REL, _POL_SEED_REL],
    )

    assert [(c['name'], c['kind']) for c in _copied_checks(interceptor)] == [
        ('strand_cap', 'path'),
        ('clean_grep', 'grep'),
    ]
    assert [entry['name'] for entry in report['substitutions']] == ['strand_cap']
    assert report['errors'] == []


@pytest.mark.asyncio
async def test_stamper_copies_a_self_scoped_filename_check_unchanged_with_a_warning(
    tmp_path,
):
    """Item 5's acceptance at the stamper: a WARN is never rewritten."""
    panel = 'frontend/src/components/AlertsPanel.tsx'
    root = _polarity_git_repo(tmp_path / 'proj')
    report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('panel', 'alpha', [
            ('alerts-panel', 'AlertsPanel', 'present', [panel]),
        ]),
        prd_stem='panel', label='alpha', files=[panel],
    )

    assert [(c['name'], c['kind'], c['pattern']) for c in _copied_checks(interceptor)] == [
        ('alerts-panel', 'grep', 'AlertsPanel'),
    ]
    assert [(w['name'], w['code']) for w in report['polarity_warnings']] == [
        ('alerts-panel', 'filename_self_scoped'),
    ]
    assert 'substitutions' not in report


@pytest.mark.asyncio
async def test_stamper_clean_report_has_no_substitutions_key(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    report, _, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('plain', 'alpha', [
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='plain', label='alpha', files=[_POL_SEED_REL],
    )

    assert 'substitutions' not in report


# ---------------------------------------------------------------------------
# Every PRD-bound batch task lands in exactly one report bucket, and a report
# that needs action says so (task 5276). The stamper never blocks the flip,
# so these buckets and the action lines are the whole signal.
# ---------------------------------------------------------------------------


def _write_sidecar(root, prd_stem, labels):
    plans_dir = root / 'plans'
    plans_dir.mkdir(exist_ok=True)
    sidecar_path = plans_dir / f'{prd_stem}-prd.capability-manifest.yaml'
    sidecar_path.write_text(_mechanical_sidecar_yaml(prd_stem, labels), encoding='utf-8')
    return sidecar_path


async def _stamp_batch(root, batch):
    """Stamp a batch given as ``[(task_id, metadata), ...]``; return (report, interceptor)."""
    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    report = await stamp_capability_manifests(
        project_root=str(root),
        ids=[tid for tid, _meta in batch],
        tasks_data=[{'id': tid, 'metadata': meta} for tid, meta in batch],
        task_interceptor=task_interceptor,
    )
    return report, task_interceptor


@pytest.mark.asyncio
async def test_unlabeled_task_is_reported_not_silently_skipped(tmp_path):
    sidecar_path = _write_sidecar(tmp_path, 'gx', ['γ'])
    original = sidecar_path.read_bytes()

    report, task_interceptor = await _stamp_batch(
        tmp_path, [('6700', {'prd_path': 'plans/gx-prd.md'})],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/gx-prd.capability-manifest.yaml',
                'stamped': [],
                'missing_labels': [],
                'errors': [],
                'unlabeled_tasks': ['6700'],
            },
        ],
        'errors': [],
    }
    assert sidecar_path.read_bytes() == original
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['prd_label', 'label', 'PRD-Task-Label'])
async def test_near_miss_key_is_reported(tmp_path, key):
    _write_sidecar(tmp_path, 'gx', ['γ'])

    report, task_interceptor = await _stamp_batch(
        tmp_path, [('6708', {'prd_path': 'plans/gx-prd.md', key: 'gamma'})],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/gx-prd.capability-manifest.yaml',
                'stamped': [],
                'missing_labels': [],
                'errors': [],
                'near_miss_keys': [
                    {'task_id': '6708', 'key': key, 'value': 'gamma', 'sidecar_label': 'γ'},
                ],
            },
        ],
        'errors': [],
    }
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_near_miss_key_whose_value_matches_no_label_names_none(tmp_path):
    _write_sidecar(tmp_path, 'gx', ['γ'])

    report, _ = await _stamp_batch(
        tmp_path, [('6708', {'prd_path': 'plans/gx-prd.md', 'prd_label': 'omega-prime'})],
    )

    assert sole_sidecar_report(report)['near_miss_keys'] == [
        {'task_id': '6708', 'key': 'prd_label', 'value': 'omega-prime', 'sidecar_label': None},
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('label', ['gamma', ' γ ', 'Γ', 'GAMMA'])
async def test_near_miss_label_is_reported_not_missing(tmp_path, label):
    sidecar_path = _write_sidecar(tmp_path, 'gx', ['γ'])
    original = sidecar_path.read_bytes()

    report, task_interceptor = await _stamp_batch(
        tmp_path, [('6709', {'prd_path': 'plans/gx-prd.md', 'prd_task_label': label})],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/gx-prd.capability-manifest.yaml',
                'stamped': [],
                'missing_labels': [],
                'errors': [],
                'near_miss_labels': [{'task_id': '6709', 'label': label, 'sidecar_label': 'γ'}],
            },
        ],
        'errors': [],
    }
    assert sidecar_path.read_bytes() == original
    task_interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_every_prd_bound_task_lands_in_exactly_one_bucket(tmp_path):
    sidecar_path = _write_sidecar(tmp_path, 'mix', ['α', 'β', 'γ', 'δ'])
    sidecar_path.write_text(
        _externally_produced(sidecar_path.read_text(encoding='utf-8'), 'δ'), encoding='utf-8',
    )
    prd = 'plans/mix-prd.md'

    report, _ = await _stamp_batch(
        tmp_path,
        [
            ('7001', {'prd_path': prd, 'prd_task_label': 'α'}),
            ('7002', {'prd_path': prd, 'prd_task_label': 'ζ'}),
            ('7003', {'prd_path': prd, 'prd_task_label': 'beta'}),
            ('7004', {'prd_path': prd, 'prd_label': 'gamma'}),
            ('7005', {'prd_path': prd}),
            ('7006', {'files': ['src/unrelated.py']}),
            ('7007', {'prd_path': prd, 'prd_task_label': 'δ'}),
        ],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/mix-prd.capability-manifest.yaml',
                'stamped': ['α'],
                'missing_labels': ['ζ'],
                'errors': [],
                'external_labels': [
                    {'task_id': '7007', 'label': 'δ', 'external_task_id': 'reify:5613'},
                ],
                'near_miss_labels': [
                    {'task_id': '7003', 'label': 'beta', 'sidecar_label': 'β'},
                ],
                'near_miss_keys': [
                    {'task_id': '7004', 'key': 'prd_label', 'value': 'gamma', 'sidecar_label': 'γ'},
                ],
                'unlabeled_tasks': ['7005'],
            },
        ],
        'errors': [],
    }
    assert '7006' not in json.dumps(report)


@pytest.mark.asyncio
async def test_unlabeled_only_follow_up_sidecar_never_displaces_a_labeled_stamp(tmp_path):
    zz_path = _write_sidecar(tmp_path, 'zz', ['alpha'])
    aa_path = _write_sidecar(tmp_path, 'aa', ['beta'])
    aa_original = aa_path.read_bytes()

    report, task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('7101', {'prd_path': 'plans/zz-prd.md', 'prd_task_label': 'alpha'}),
            ('7102', {'prd_path': 'plans/aa-prd.md'}),
        ],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/aa-prd.capability-manifest.yaml',
                'stamped': [],
                'missing_labels': [],
                'errors': [],
                'unlabeled_tasks': ['7102'],
            },
            {
                'path': 'plans/zz-prd.capability-manifest.yaml',
                'stamped': ['alpha'],
                'missing_labels': [],
                'errors': [],
            },
        ],
        'errors': [],
    }
    assert aa_path.read_bytes() == aa_original
    assert load_capability_manifest(zz_path).tasks[0].task_id == 7101
    task_interceptor.update_task.assert_called_once()
    call = task_interceptor.update_task.call_args
    assert call.args[0] == '7101'
    copied = json.loads(call.kwargs['metadata'])['delivered_checks']
    assert [check['name'] for check in copied] == ['grep_check_alpha']


@pytest.mark.asyncio
async def test_two_sidecars_each_report_their_own_buckets(tmp_path):
    """Each PRD-bound task lands in exactly one bucket of its OWN sidecar's
    report; a task whose sidecar is absent appears only under the envelope's
    sidecar_not_found. The absent-sidecar task names label α too, so a label
    binding computed across the whole batch would stamp the wrong task id
    onto sa's α block."""
    sa_path = _write_sidecar(tmp_path, 'sa', ['α', 'β'])
    sb_path = _write_sidecar(tmp_path, 'sb', ['γ'])

    report, task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('7203', {'prd_path': 'plans/sb-prd.md', 'prd_task_label': 'γ'}),
            ('7201', {'prd_path': 'plans/sa-prd.md', 'prd_task_label': 'α'}),
            ('7205', {'prd_path': 'plans/gone-prd.md', 'prd_task_label': 'α'}),
            ('7204', {'prd_path': 'plans/sb-prd.md', 'prd_task_label': 'ζ'}),
            ('7202', {'prd_path': 'plans/sa-prd.md'}),
        ],
    )

    assert report == {
        'sidecars': [
            {
                'path': 'plans/sa-prd.capability-manifest.yaml',
                'stamped': ['α'],
                'missing_labels': [],
                'errors': [],
                'unlabeled_tasks': ['7202'],
            },
            {
                'path': 'plans/sb-prd.capability-manifest.yaml',
                'stamped': ['γ'],
                'missing_labels': ['ζ'],
                'errors': [],
            },
        ],
        'errors': [],
        'sidecar_not_found': {
            'root': str(tmp_path.resolve()),
            'paths': ['plans/gone-prd.capability-manifest.yaml'],
        },
    }
    assert {t.label: t.task_id for t in load_capability_manifest(sa_path).tasks} == {
        'α': 7201, 'β': None,
    }
    assert {t.label: t.task_id for t in load_capability_manifest(sb_path).tasks} == {'γ': 7203}
    assert sorted(call.args[0] for call in task_interceptor.update_task.call_args_list) == [
        '7201', '7203',
    ]


@pytest.mark.asyncio
async def test_malformed_sidecar_beside_a_good_one_errs_alone(tmp_path):
    """A sidecar that fails to load carries exactly its load error in its own
    report, while its sibling in the same batch still stamps and copies with a
    clean report, and the envelope's batch-level errors stay empty."""
    good_path = _write_sidecar(tmp_path, 'good', ['alpha'])
    bad_path = tmp_path / 'plans' / 'bad-prd.capability-manifest.yaml'
    bad_path.write_text(_MALFORMED_SIDECAR_YAML, encoding='utf-8')
    bad_rel = 'plans/bad-prd.capability-manifest.yaml'

    report, task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('7401', {'prd_path': 'plans/bad-prd.md', 'prd_task_label': 'beta'}),
            ('7402', {'prd_path': 'plans/good-prd.md', 'prd_task_label': 'alpha'}),
        ],
    )

    assert report is not None
    assert set(report) == {'sidecars', 'errors'}
    assert report['errors'] == []
    bad_report, good_report = report['sidecars']
    (bad_error,) = bad_report['errors']
    assert bad_report == {
        'path': bad_rel, 'stamped': [], 'missing_labels': [], 'errors': [bad_error],
    }
    assert bad_error.startswith(f'{bad_rel}: failed to load/validate sidecar — ')
    assert 'expect' in bad_error
    assert good_report == {
        'path': 'plans/good-prd.capability-manifest.yaml',
        'stamped': ['alpha'],
        'missing_labels': [],
        'errors': [],
    }
    assert bad_path.read_text(encoding='utf-8') == _MALFORMED_SIDECAR_YAML
    assert load_capability_manifest(good_path).tasks[0].task_id == 7402
    task_interceptor.update_task.assert_called_once()
    assert task_interceptor.update_task.call_args.args[0] == '7402'


@pytest.mark.asyncio
async def test_unexpected_failure_in_one_sidecar_spares_its_siblings(tmp_path, caplog):
    """A failure the stamper never anticipated inside one sidecar's steps is
    that sidecar's own report: the sidecar stamped before it keeps a report
    that agrees with its stamped file, and the one after it still stamps. An
    unhashable prd_task_label, which nothing validates, is such a failure."""
    aa_path = _write_sidecar(tmp_path, 'aa', ['alpha'])
    mm_path = _write_sidecar(tmp_path, 'mm', ['alpha'])
    mm_original = mm_path.read_bytes()
    zz_path = _write_sidecar(tmp_path, 'zz', ['omega'])
    mm_rel = 'plans/mm-prd.capability-manifest.yaml'

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        report, task_interceptor = await _stamp_batch(
            tmp_path,
            [
                ('7301', {'prd_path': 'plans/aa-prd.md', 'prd_task_label': 'alpha'}),
                ('7302', {'prd_path': 'plans/mm-prd.md', 'prd_task_label': ['alpha']}),
                ('7303', {'prd_path': 'plans/zz-prd.md', 'prd_task_label': 'omega'}),
            ],
        )

    assert report is not None
    assert set(report) == {'sidecars', 'errors'}
    assert report['errors'] == []
    aa_report, mm_report, zz_report = report['sidecars']
    assert aa_report == {
        'path': 'plans/aa-prd.capability-manifest.yaml',
        'stamped': ['alpha'],
        'missing_labels': [],
        'errors': [],
    }
    (mm_error,) = mm_report['errors']
    assert mm_report == {'path': mm_rel, 'stamped': [], 'missing_labels': [], 'errors': [mm_error]}
    assert mm_error.startswith(f'{mm_rel}: unexpected error — ')
    assert 'unhashable' in mm_error
    assert zz_report == {
        'path': 'plans/zz-prd.capability-manifest.yaml',
        'stamped': ['omega'],
        'missing_labels': [],
        'errors': [],
    }
    assert load_capability_manifest(aa_path).tasks[0].task_id == 7301
    assert load_capability_manifest(zz_path).tasks[0].task_id == 7303
    assert mm_path.read_bytes() == mm_original
    assert sorted(call.args[0] for call in task_interceptor.update_task.call_args_list) == [
        '7301', '7303',
    ]
    assert [r for r in caplog.records if r.exc_info and mm_rel in r.getMessage()]


@pytest.mark.asyncio
async def test_refused_and_absent_sidecars_with_none_existing_still_report(tmp_path):
    """With no derived sidecar on disk, a refused path beside an absent one is
    still an envelope rather than the None no-op: the refusal under errors,
    the absent path under sidecar_not_found, and no per-sidecar report."""
    project_root = tmp_path / 'proj'
    project_root.mkdir()

    report, task_interceptor = await _stamp_batch(
        project_root,
        [
            ('7501', {'prd_path': '../outside/evil-prd.md', 'prd_task_label': 'alpha'}),
            ('7502', {'prd_path': 'plans/gone-prd.md', 'prd_task_label': 'beta'}),
        ],
    )

    assert report is not None
    root = project_root.resolve()
    (refusal,) = report['errors']
    assert report == {
        'sidecars': [],
        'errors': [refusal],
        'sidecar_not_found': {
            'root': str(root), 'paths': ['plans/gone-prd.capability-manifest.yaml'],
        },
    }
    assert refusal == (
        'prd_path(s) refused by shared.capability_manifest.sidecar_for (not a str, '
        f'unresolvable, or outside the sidecar root {root}): '
        'task 7501: ../outside/evil-prd.capability-manifest.yaml'
    )
    assert stamping_action_required(report) == [f'stamping error — {refusal}']
    task_interceptor.update_task.assert_not_called()


# A prd_path shared.capability_manifest.sidecar_for refuses although it is
# truthy: a non-str value, and a str carrying a NUL that Path.resolve rejects.
# Each row carries, as a literal, how the stamper names the refused value.
_UNADMITTABLE_PRD_PATHS = [
    pytest.param(7, '7', id='int'),
    pytest.param(['plans/x-prd.md'], "['plans/x-prd.md']", id='list'),
    pytest.param(
        'plans/a\x00b-prd.md', 'plans/a\x00b-prd.capability-manifest.yaml', id='nul',
    ),
]


def _refusal_cause(root):
    return (
        'prd_path(s) refused by shared.capability_manifest.sidecar_for (not a str, '
        f'unresolvable, or outside the sidecar root {root.resolve()})'
    )


@pytest.mark.asyncio
@pytest.mark.defect('review:6764:bc4f32dba38f')
@pytest.mark.parametrize(('bad_prd_path', 'refused_name'), _UNADMITTABLE_PRD_PATHS)
async def test_an_unadmittable_prd_path_is_refused_and_its_siblings_still_stamp(
    tmp_path, bad_prd_path, refused_name,
):
    """One batch task whose prd_path sidecar_for refuses costs only that task.

    The good sidecar beside it is stamped and copied, and the bad task is named
    once in the envelope's refusal entry, never through the never-raise
    backstop's 'unexpected error'.
    """
    _write_sidecar(tmp_path, 'good', ['beta'])

    report, task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('8101', {'prd_path': bad_prd_path, 'prd_task_label': 'alpha'}),
            ('8102', {'prd_path': 'plans/good-prd.md', 'prd_task_label': 'beta'}),
        ],
    )

    assert report is not None
    (good,) = report['sidecars']
    assert good['path'] == 'plans/good-prd.capability-manifest.yaml'
    assert good['stamped'] == ['beta']
    assert good['errors'] == []
    task_interceptor.update_task.assert_called_once()
    assert task_interceptor.update_task.call_args.args[0] == '8102'
    (refusal,) = report['errors']
    assert refusal == f'{_refusal_cause(tmp_path)}: task 8101: {refused_name}'


@pytest.mark.asyncio
@pytest.mark.defect('review:6764:bc4f32dba38f')
@pytest.mark.parametrize(('bad_prd_path', 'refused_name'), _UNADMITTABLE_PRD_PATHS)
async def test_a_batch_of_only_unadmittable_prd_paths_is_the_none_no_op(
    tmp_path, caplog, bad_prd_path, refused_name,
):
    """Alone in its batch, such a task admits no sidecar: None, plus one WARNING naming it."""
    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        report, task_interceptor = await _stamp_batch(
            tmp_path, [('8103', {'prd_path': bad_prd_path, 'prd_task_label': 'alpha'})],
        )

    assert report is None
    task_interceptor.update_task.assert_not_called()
    warnings = [
        r for r in caplog.records
        if r.levelname == 'WARNING' and r.name == 'fused_memory.server.manifest_stamping'
    ]
    assert len(warnings) == 1, [r.getMessage() for r in warnings]
    assert warnings[0].getMessage() == (
        f'stamp_capability_manifests: {_refusal_cause(tmp_path)}, refusing to '
        f"read/write: {[f'task 8103: {refused_name}']!r}"
    )


@pytest.mark.asyncio
async def test_two_spellings_of_one_prd_path_stamp_one_sidecar_once(tmp_path):
    """'./plans/x-prd.md' and 'plans/x-prd.md' name one sidecar: one report, under
    its normalized path, stamping both labels in sidecar order."""
    _write_sidecar(tmp_path, 'x', ['α', 'β'])

    report, _task_interceptor = await _stamp_batch(
        tmp_path,
        [
            ('8104', {'prd_path': './plans/x-prd.md', 'prd_task_label': 'α'}),
            ('8105', {'prd_path': 'plans/x-prd.md', 'prd_task_label': 'β'}),
        ],
    )

    sidecar_report = sole_sidecar_report(report)
    assert sidecar_report['path'] == 'plans/x-prd.capability-manifest.yaml'
    assert sidecar_report['stamped'] == ['α', 'β']


_CLEAN_SIDECAR_REPORT = {
    'path': 'plans/x-prd.capability-manifest.yaml',
    'stamped': ['α'],
    'missing_labels': [],
    'errors': [],
}
_CLEAN_REPORT = {'sidecars': [_CLEAN_SIDECAR_REPORT], 'errors': []}


@pytest.mark.parametrize(
    'report',
    [
        pytest.param(_CLEAN_REPORT, id='clean'),
        pytest.param(
            {
                'sidecars': [
                    {
                        **_CLEAN_SIDECAR_REPORT,
                        'polarity_warnings': [
                            {
                                'task_id': '1', 'label': 'α', 'name': 'n',
                                'code': 'absent_overbroad', 'severity': 'warn',
                                'message': 'advisory',
                            },
                        ],
                    },
                ],
                'errors': [],
            },
            id='polarity-warnings-only',
        ),
    ],
)
def test_clean_report_needs_no_action(report):
    assert stamping_action_required(report) == []


def test_action_required_has_one_line_per_non_clean_entry():
    x_rel = 'plans/x-prd.capability-manifest.yaml'
    y_rel = 'plans/y-prd.capability-manifest.yaml'
    report = {
        'sidecars': [
            {
                **_CLEAN_SIDECAR_REPORT,
                'missing_labels': ['ζ', 'η'],
                'errors': [f'{x_rel}: something broke'],
                'near_miss_labels': [{'task_id': '7003', 'label': 'beta', 'sidecar_label': 'β'}],
                'near_miss_keys': [
                    {'task_id': '7004', 'key': 'prd_label', 'value': 'gamma', 'sidecar_label': 'γ'},
                ],
                'unlabeled_tasks': ['7005'],
                'external_labels': [
                    {'task_id': '7007', 'label': 'δ', 'external_task_id': 'reify:5613'},
                ],
            },
            {
                'path': y_rel,
                'stamped': [],
                'missing_labels': [],
                'errors': [],
                'unlabeled_tasks': ['7105'],
            },
        ],
        'errors': [
            'prd_path(s) refused by shared.capability_manifest.sidecar_for (not a str, '
            'unresolvable, or outside the sidecar root /r): task 7009: ../evil'
        ],
    }

    lines = stamping_action_required(report)

    def naming(needle):
        return [line for line in lines if needle in line]

    assert len(lines) == 9
    assert len(naming('ζ')) == 1
    assert len(naming('η')) == 1
    assert len(naming('something broke')) == 1
    for task_id in ('7003', '7004', '7005', '7007', '7105'):
        (line,) = naming(task_id)
        assert 'prd_task_label' in line
    assert all(line.startswith(f'{x_rel}: ') for line in lines[:7])
    assert lines[7].startswith(f'{y_rel}: ')
    (batch_line,) = naming('task 7009: ../evil')
    assert batch_line == lines[8]


@pytest.mark.asyncio
async def test_report_needing_action_logs_one_warning_naming_the_sidecar(tmp_path, caplog):
    _write_sidecar(tmp_path, 'gx', ['γ'])

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        await _stamp_batch(tmp_path, [('6700', {'prd_path': 'plans/gx-prd.md'})])

    warnings = [
        r for r in caplog.records
        if r.name == 'fused_memory.server.manifest_stamping' and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert 'plans/gx-prd.capability-manifest.yaml' in warnings[0].getMessage()


@pytest.mark.asyncio
async def test_batch_with_two_sidecars_needing_action_logs_one_warning_naming_both(
    tmp_path, caplog,
):
    _write_sidecar(tmp_path, 'gx', ['γ'])
    _write_sidecar(tmp_path, 'hx', ['η'])

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        await _stamp_batch(
            tmp_path,
            [('6700', {'prd_path': 'plans/gx-prd.md'}), ('6701', {'prd_path': 'plans/hx-prd.md'})],
        )

    warnings = [
        r for r in caplog.records
        if r.name == 'fused_memory.server.manifest_stamping' and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert 'plans/gx-prd.capability-manifest.yaml' in message
    assert 'plans/hx-prd.capability-manifest.yaml' in message


@pytest.mark.asyncio
async def test_clean_stamp_logs_no_warning(tmp_path, caplog):
    plans_dir = tmp_path / 'plans'
    plans_dir.mkdir()
    (plans_dir / 'cl-prd.capability-manifest.yaml').write_text(
        _mechanical_sidecar_yaml('cl', [], manual_labels=['alpha']), encoding='utf-8',
    )

    with caplog.at_level(logging.WARNING, logger='fused_memory.server.manifest_stamping'):
        report, _ = await _stamp_batch(
            tmp_path, [('6800', {'prd_path': 'plans/cl-prd.md', 'prd_task_label': 'alpha'})],
        )

    assert sole_sidecar_report(report)['stamped'] == ['alpha']
    assert [
        r for r in caplog.records
        if r.name == 'fused_memory.server.manifest_stamping' and r.levelno == logging.WARNING
    ] == []


# ---------------------------------------------------------------------------
# delivered_checks_stamp (task 5489): the manifest re-sync's base record,
# written in the SAME update_task call as delivered_checks, and only when
# main resolves (fused_memory/server/manifest_resync.py owns the rule).
# ---------------------------------------------------------------------------


def _write_payload(task_interceptor):
    return json.loads(task_interceptor.update_task.call_args.kwargs['metadata'])


def _main_sha(root):
    return subprocess.run(
        ['git', '-C', str(root), 'rev-parse', 'main'],
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def _sidecar_block(sidecar_path, label):
    """The one block with *label* in the sidecar at *sidecar_path*."""
    (block,) = [task for task in load_capability_manifest(sidecar_path).tasks if task.label == label]
    return block


@pytest.mark.asyncio
async def test_stamper_writes_the_stamp_with_delivered_checks(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    _report, interceptor, sidecar_path = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('stamp', 'alpha', [
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='stamp', label='alpha', files=[_POL_SEED_REL],
    )

    interceptor.update_task.assert_called_once()
    payload = _write_payload(interceptor)
    raw = mechanical_check_entries(_sidecar_block(sidecar_path, 'alpha'))
    assert payload['delivered_checks'] == raw
    assert payload['delivered_checks_stamp'] == {
        'sidecar': 'plans/stamp-prd.capability-manifest.yaml',
        'label': 'alpha',
        'sidecar_digest': checks_digest(raw),
        'copied_digest': checks_digest(raw),
        'main_at_stamp': _main_sha(root),
    }


@pytest.mark.asyncio
async def test_stamp_digests_the_original_grep_and_the_written_substitute_apart(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    _report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('substamp', 'alpha', [_POL_STRAND_CHECK]),
        prd_stem='substamp', label='alpha', files=[_POL_STRAND_REL],
    )

    stamp = _write_payload(interceptor)['delivered_checks_stamp']
    assert stamp['sidecar_digest'] == checks_digest([_STRAND_REPLACED])
    assert stamp['copied_digest'] == checks_digest([_STRAND_SUBSTITUTE])
    assert stamp['sidecar_digest'] != stamp['copied_digest']


@pytest.mark.asyncio
async def test_stamp_copied_digest_covers_only_the_copied_sibling(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    _report, interceptor, sidecar_path = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('refstamp', 'alpha', [
            ('vacuous_grep', _POL_LANDED, 'present', [_POL_SEED_REL]),
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='refstamp', label='alpha', files=[_POL_SEED_REL],
    )

    payload = _write_payload(interceptor)
    raw = mechanical_check_entries(_sidecar_block(sidecar_path, 'alpha'))
    [clean] = [entry for entry in raw if entry['name'] == 'clean_grep']
    assert payload['delivered_checks'] == [clean]
    assert payload['delivered_checks_stamp']['copied_digest'] == checks_digest([clean])
    assert payload['delivered_checks_stamp']['sidecar_digest'] == checks_digest(raw)


@pytest.mark.asyncio
async def test_manual_only_label_in_a_git_repo_writes_no_stamp(tmp_path):
    root = _polarity_git_repo(tmp_path / 'proj')
    plans_dir = root / 'plans'
    plans_dir.mkdir()
    (plans_dir / 'manual-prd.capability-manifest.yaml').write_text(
        _mechanical_sidecar_yaml('manual', [], manual_labels=['alpha']), encoding='utf-8',
    )
    interceptor = AsyncMock()
    interceptor.update_task = AsyncMock(return_value={'success': True})

    report = await stamp_capability_manifests(
        project_root=str(root),
        ids=['401'],
        tasks_data=[{
            'id': '401',
            'metadata': {'prd_path': 'plans/manual-prd.md', 'prd_task_label': 'alpha'},
        }],
        task_interceptor=interceptor,
    )

    assert sole_sidecar_report(report)['stamped'] == ['alpha']
    interceptor.update_task.assert_not_called()


@pytest.mark.asyncio
async def test_unresolvable_main_writes_delivered_checks_without_a_stamp(tmp_path):
    root = tmp_path / 'proj'  # deliberately NOT a git repo, so main cannot resolve
    _report, interceptor, _ = await _stamp_polarity(
        root,
        _polarity_sidecar_yaml('nomain', 'alpha', [
            ('clean_grep', _POL_FUTURE, 'present', [_POL_SEED_REL]),
        ]),
        prd_stem='nomain', label='alpha', files=[_POL_SEED_REL],
    )

    interceptor.update_task.assert_called_once()
    payload = _write_payload(interceptor)
    assert set(payload) == {'delivered_checks'}
    assert [c['name'] for c in payload['delivered_checks']] == ['clean_grep']
