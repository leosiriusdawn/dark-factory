"""Tests for shared.cgroup_placement — C5's shared half.

PRD ``plans/per-consumer-resource-recording-prd.md`` C5/D9: what a cgroup
placement hands one agent spawn, and the reading it returns after the
attempt. Kernel-format counter files are written into ``tmp_path`` here, the
same way ``shared/tests/test_cgroup_stats.py`` does.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from types import MappingProxyType

import pytest

from shared.cgroup_placement import (
    RESOURCE_COLUMNS,
    AttemptResources,
    CgroupCapture,
    SpawnPlacement,
    read_attempt_resources,
    resource_column_values,
)

_C5_COLUMNS = (
    'cgroup_capture',
    'cgroup_capture_reason',
    'cpu_usec',
    'memory_peak_bytes',
    'swap_peak_bytes',
    'cpu_stall_some_usec',
    'memory_stall_some_usec',
    'memory_stall_full_usec',
    'io_stall_some_usec',
)
_MEASUREMENTS = _C5_COLUMNS[2:]

_CHILD_FILES = {
    'cpu.stat': 'usage_usec 4200\nuser_usec 4000\nsystem_usec 200\n',
    'memory.peak': '67108864\n',
    'memory.swap.peak': '4096\n',
    'cpu.pressure': (
        'some avg10=0.00 avg60=0.00 avg300=0.00 total=11\n'
        'full avg10=0.00 avg60=0.00 avg300=0.00 total=12\n'
    ),
    'memory.pressure': (
        'some avg10=0.00 avg60=0.00 avg300=0.00 total=21\n'
        'full avg10=0.00 avg60=0.00 avg300=0.00 total=22\n'
    ),
    'io.pressure': (
        'some avg10=0.00 avg60=0.00 avg300=0.00 total=31\n'
        'full avg10=0.00 avg60=0.00 avg300=0.00 total=32\n'
    ),
    'cgroup.procs': '',
}


def _child(tmp_path: Path, files: dict[str, str] | None = None) -> Path:
    directory = tmp_path / 'agent-1'
    directory.mkdir()
    for name, text in (_CHILD_FILES if files is None else files).items():
        (directory / name).write_text(text)
    return directory


_BASE = AttemptResources(
    cgroup_capture=CgroupCapture.EXIT,
    cgroup_capture_reason='read after exit',
    cpu_usec=1,
    memory_peak_bytes=2,
    swap_peak_bytes=3,
    cpu_stall_some_usec=4,
    memory_stall_some_usec=5,
    memory_stall_full_usec=6,
    io_stall_some_usec=7,
)


def _measured(**overrides: object) -> AttemptResources:
    # dataclasses.replace re-runs __post_init__, so every invariant is checked.
    return dataclasses.replace(_BASE, **overrides)


class TestCgroupCapture:
    def test_values_are_exactly_the_three_c5_captures(self):
        assert [member.value for member in CgroupCapture] == [
            'exit',
            'lingering',
            'unavailable',
        ]


class TestAttemptResourcesInvariants:
    def test_a_measured_record_builds(self):
        record = _measured()
        assert record.cpu_usec == 1
        assert record.cgroup_capture is CgroupCapture.EXIT

    def test_lingering_is_a_measured_capture(self):
        assert _measured(cgroup_capture=CgroupCapture.LINGERING).cpu_usec == 1

    def test_a_plain_string_capture_is_refused(self):
        with pytest.raises(ValueError, match="cgroup_capture.*'exit'"):
            _measured(cgroup_capture='exit')

    @pytest.mark.parametrize('reason', ['', None, 5])
    def test_the_reason_must_be_a_non_empty_str(self, reason):
        with pytest.raises(ValueError, match='cgroup_capture_reason'):
            _measured(cgroup_capture_reason=reason)

    @pytest.mark.parametrize('field', _MEASUREMENTS)
    @pytest.mark.parametrize('bad', [-1, 1.5, '3', True])
    def test_a_measurement_is_a_non_negative_int_or_none(self, field, bad):
        with pytest.raises(ValueError, match=rf'{field}.*{bad!r}'):
            _measured(**{field: bad})

    @pytest.mark.parametrize('field', [f for f in _MEASUREMENTS if f != 'cpu_usec'])
    def test_a_measurement_other_than_cpu_may_be_none(self, field):
        assert getattr(_measured(**{field: None}), field) is None

    @pytest.mark.parametrize('field', _MEASUREMENTS)
    def test_an_unavailable_record_carries_no_measurement(self, field):
        with pytest.raises(ValueError, match=field):
            dataclasses.replace(AttemptResources.unavailable('no child'), **{field: 9})

    @pytest.mark.parametrize('capture', [CgroupCapture.EXIT, CgroupCapture.LINGERING])
    @pytest.mark.parametrize('cpu_usec', [0, None])
    def test_a_measured_record_needs_cpu_usage(self, capture, cpu_usec):
        with pytest.raises(ValueError, match=rf'cpu_usec.*{cpu_usec!r}'):
            _measured(cgroup_capture=capture, cpu_usec=cpu_usec)

    def test_the_record_is_frozen(self):
        record = _measured()
        with pytest.raises(dataclasses.FrozenInstanceError):
            AttemptResources.__setattr__(record, 'cpu_usec', 5)

    def test_unavailable_builds_the_measurement_free_record(self):
        record = AttemptResources.unavailable('before_spawn raised OSError')
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert record.cgroup_capture_reason == 'before_spawn raised OSError'
        assert all(getattr(record, name) is None for name in _MEASUREMENTS)

    def test_unavailable_refuses_an_empty_reason(self):
        with pytest.raises(ValueError, match='cgroup_capture_reason'):
            AttemptResources.unavailable('')


class TestReadAttemptResources:
    def test_maps_every_file_to_its_column(self, tmp_path):
        record = read_attempt_resources(_child(tmp_path), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.EXIT
        assert (
            record.cpu_usec,
            record.memory_peak_bytes,
            record.swap_peak_bytes,
            record.cpu_stall_some_usec,
            record.memory_stall_some_usec,
            record.memory_stall_full_usec,
            record.io_stall_some_usec,
        ) == (4200, 67108864, 4096, 11, 21, 22, 31)

    @pytest.mark.parametrize('capture', [CgroupCapture.EXIT, CgroupCapture.LINGERING])
    def test_keeps_the_capture_and_names_the_directory(self, tmp_path, capture):
        directory = _child(tmp_path)
        record = read_attempt_resources(directory, capture=capture)
        assert record.cgroup_capture is capture
        assert str(directory) in record.cgroup_capture_reason

    def test_a_missing_file_reads_none_never_zero(self, tmp_path):
        files = {k: v for k, v in _CHILD_FILES.items() if k != 'memory.swap.peak'}
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.EXIT
        assert record.swap_peak_bytes is None
        assert record.memory_peak_bytes == 67108864

    def test_a_missing_directory_reads_unavailable(self, tmp_path):
        directory = tmp_path / 'never-made'
        record = read_attempt_resources(directory, capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert str(directory) in record.cgroup_capture_reason

    def test_a_garbage_memory_peak_reads_unavailable_naming_it(self, tmp_path):
        files = {**_CHILD_FILES, 'memory.peak': 'lots\n'}
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert 'memory.peak' in record.cgroup_capture_reason

    def test_no_cpu_stat_reads_unavailable(self, tmp_path):
        files = {k: v for k, v in _CHILD_FILES.items() if k != 'cpu.stat'}
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert 'usage_usec' in record.cgroup_capture_reason

    def test_no_usage_usec_reads_unavailable(self, tmp_path):
        files = {**_CHILD_FILES, 'cpu.stat': 'user_usec 4000\n'}
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert 'usage_usec' in record.cgroup_capture_reason

    def test_zero_usage_reads_unavailable_as_never_joined(self, tmp_path):
        files = {**_CHILD_FILES, 'cpu.stat': 'usage_usec 0\n'}
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert 'no process ran' in record.cgroup_capture_reason

    def test_memory_stat_and_events_are_never_opened(self, tmp_path):
        files = {
            **_CHILD_FILES,
            'memory.stat': 'not a counter file\n',
            'memory.events': 'garbage garbage garbage\n',
        }
        record = read_attempt_resources(_child(tmp_path, files), capture=CgroupCapture.EXIT)
        assert record.cgroup_capture is CgroupCapture.EXIT
        assert record.cpu_usec == 4200


class TestSpawnPlacement:
    def test_a_relative_cgroup_dir_is_refused(self):
        with pytest.raises(ValueError, match='agent-1'):
            SpawnPlacement(cgroup_dir=Path('agent-1'))

    def test_env_defaults_to_empty(self, tmp_path):
        assert dict(SpawnPlacement(cgroup_dir=tmp_path).env) == {}

    def test_env_is_read_only(self, tmp_path):
        source = {'A': 'b'}
        placed = SpawnPlacement(cgroup_dir=tmp_path, env=source)
        source['A'] = 'c'
        assert placed.env['A'] == 'b'
        assert isinstance(placed.env, MappingProxyType)

    @pytest.mark.parametrize('env', [{1: 'b'}, {'A': 2}, {'A': None}])
    def test_env_refuses_non_str_keys_or_values(self, tmp_path, env):
        with pytest.raises(ValueError, match='env'):
            SpawnPlacement(cgroup_dir=tmp_path, env=env)

    @pytest.mark.parametrize(
        'name',
        [
            'ANTHROPIC_API_KEY',
            'CLAUDE_CODE_OAUTH_TOKEN',
            'CLAUDE_OAUTH_TOKEN_ALICE',
            'CLAUDE_CONFIG_DIR',
            'ANTHROPIC_BASE_URL',
            'ANTHROPIC_AUTH_TOKEN',
        ],
    )
    def test_env_refuses_secret_and_identity_names(self, tmp_path, name):
        with pytest.raises(ValueError, match=name):
            SpawnPlacement(cgroup_dir=tmp_path, env={name: 'x'})

    def test_is_hashable_and_equal_placements_hash_equal(self, tmp_path):
        first = SpawnPlacement(cgroup_dir=tmp_path, env={'A': 'b'})
        second = SpawnPlacement(cgroup_dir=tmp_path, env={'A': 'b'})
        assert first == second
        assert hash(first) == hash(second)


class TestResourceColumns:
    def test_names_are_the_nine_c5_columns_in_order(self):
        assert tuple(name for name, _ in RESOURCE_COLUMNS) == _C5_COLUMNS

    def test_names_are_the_record_fields_in_order(self):
        assert tuple(name for name, _ in RESOURCE_COLUMNS) == tuple(
            field.name for field in dataclasses.fields(AttemptResources)
        )

    def test_every_tail_is_nullable_with_no_default(self):
        tails = dict(RESOURCE_COLUMNS)
        assert tails['cgroup_capture'] == 'TEXT'
        assert tails['cgroup_capture_reason'] == 'TEXT'
        assert all(tails[name] == 'INTEGER' for name in _MEASUREMENTS)

    def test_none_is_nine_nulls(self):
        assert resource_column_values(None) == (None,) * 9

    def test_a_record_gives_its_values_in_column_order(self):
        values = resource_column_values(_measured())
        assert values == ('exit', 'read after exit', 1, 2, 3, 4, 5, 6, 7)
        assert type(values[0]) is str

    @pytest.mark.parametrize('bad', ['exit', {'cgroup_capture': 'exit'}, 0])
    def test_a_non_record_raises_type_error(self, bad):
        with pytest.raises(TypeError):
            resource_column_values(bad)
