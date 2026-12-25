"""Tests for orchestrator/host_disk.py — the one disk-free measurement for verify hosts."""

import dataclasses
import json
import re
import shutil
from pathlib import Path

import pytest
from _orch_helpers import HostDiskUsage

from orchestrator.host_disk import (
    HostDiskReading,
    floor_bytes_from_gib,
    parse_host_disk_reply,
    read_host_disk,
    volume_free_bytes,
)

GIB = 2**30


class TestBelowFloor:
    def test_free_under_the_floor_is_below_it(self):
        assert HostDiskReading('/w', free_bytes=5 * GIB, floor_bytes=66 * GIB).below_floor

    def test_free_equal_to_the_floor_is_not_below_it(self):
        assert not HostDiskReading('/w', free_bytes=66 * GIB, floor_bytes=66 * GIB).below_floor

    def test_free_over_the_floor_is_not_below_it(self):
        assert not HostDiskReading('/w', free_bytes=70 * GIB, floor_bytes=66 * GIB).below_floor


class TestWire:
    READING = HostDiskReading('/home/leo/src/reify/.worktrees', 5 * GIB, 66 * GIB)

    def test_round_trips(self):
        assert HostDiskReading.from_wire(self.READING.to_wire()) == self.READING

    def test_to_wire_is_the_asdict_shape(self):
        assert self.READING.to_wire() == dataclasses.asdict(self.READING)

    @pytest.mark.parametrize(
        ('value', 'named'),
        [
            (['/w', 1, 2], "['/w', 1, 2]"),
            ({'path': '/w', 'free_bytes': 1}, 'floor_bytes'),
            ({'path': '/w', 'free_bytes': 1, 'floor_bytes': 2, 'extra': 3}, 'extra'),
            ({'path': 7, 'free_bytes': 1, 'floor_bytes': 2}, '7'),
            ({'path': '/w', 'free_bytes': True, 'floor_bytes': 2}, 'True'),
            ({'path': '/w', 'free_bytes': -1, 'floor_bytes': 2}, '-1'),
            ({'path': '/w', 'free_bytes': 1.5, 'floor_bytes': 2}, '1.5'),
            ({'path': '/w', 'free_bytes': 1, 'floor_bytes': False}, 'False'),
            ({'path': '/w', 'free_bytes': 1, 'floor_bytes': -2}, '-2'),
            ({'path': '/w', 'free_bytes': 1, 'floor_bytes': '2'}, "'2'"),
        ],
    )
    def test_from_wire_rejects_a_bad_value_and_names_it(self, value, named):
        with pytest.raises(TypeError, match=re.escape(named)):
            HostDiskReading.from_wire(value)


class TestParseReply:
    def test_parses_a_reading(self):
        reading = HostDiskReading('/w', 5 * GIB, 66 * GIB)
        assert parse_host_disk_reply(json.dumps(reading.to_wire())) == reading

    def test_non_json_stdout_is_a_value_error(self):
        with pytest.raises(ValueError):
            parse_host_disk_reply('bash: orchestrator: command not found')

    def test_json_of_the_wrong_shape_is_a_type_error(self):
        with pytest.raises(TypeError):
            parse_host_disk_reply(json.dumps({'path': '/w'}))


class TestFloorFromGib:
    def test_converts_gib_to_bytes(self):
        assert floor_bytes_from_gib(66) == 66 * 2**30

    def test_zero_is_zero(self):
        assert floor_bytes_from_gib(0) == 0


class TestReadHostDisk:
    # The volume is shared with every other process on the host, so its free
    # figure moves between any two reads: assert only what no concurrent
    # writer can change.
    @staticmethod
    def _assert_a_real_reading(reading: HostDiskReading, volume: Path) -> None:
        assert 0 <= reading.free_bytes <= shutil.disk_usage(volume).total

    def test_reads_the_volume_free_figure(self, tmp_path):
        reading = read_host_disk(tmp_path, floor_bytes=123)

        self._assert_a_real_reading(reading, tmp_path)
        assert reading.path == str(tmp_path)
        assert reading.floor_bytes == 123

    def test_a_missing_path_is_measured_at_its_nearest_existing_ancestor(self, tmp_path):
        reading = read_host_disk(tmp_path / 'a' / 'b', floor_bytes=0)

        self._assert_a_real_reading(reading, tmp_path)
        assert reading.path == str(tmp_path)

    def test_a_real_reading_is_never_below_a_zero_floor(self, tmp_path):
        assert not read_host_disk(tmp_path, floor_bytes=0).below_floor

    def test_a_real_reading_is_below_a_floor_no_volume_reaches(self, tmp_path):
        assert read_host_disk(tmp_path, floor_bytes=2**62).below_floor


class TestVolumeFreeBytes:
    def test_is_the_volume_free_figure(self, tmp_path, monkeypatch):
        def _known_usage(path):
            return HostDiskUsage(total=50_000, used=37_655, free=12_345)

        monkeypatch.setattr(shutil, 'disk_usage', _known_usage)

        assert volume_free_bytes(tmp_path) == 12_345

    def test_an_unreadable_volume_raises_to_the_caller(self, tmp_path, monkeypatch):
        def _stat_failed(path):
            raise OSError('stat failed')

        monkeypatch.setattr(shutil, 'disk_usage', _stat_failed)

        with pytest.raises(OSError, match='stat failed'):
            volume_free_bytes(tmp_path)
