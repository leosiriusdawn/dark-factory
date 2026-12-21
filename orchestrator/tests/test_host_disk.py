"""Tests for orchestrator/host_disk.py — the one disk-free measurement for verify hosts."""

import dataclasses
import json
import re
import shutil

import pytest

from orchestrator.host_disk import (
    HostDiskReading,
    floor_bytes_from_gib,
    parse_host_disk_reply,
    read_host_disk,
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
    # figure can move between two reads: bracket the reading by one before and
    # one after instead of comparing against a single later read.
    def _free_around(self, tmp_path, measure):
        before = shutil.disk_usage(tmp_path).free
        reading = measure()
        after = shutil.disk_usage(tmp_path).free
        assert min(before, after) <= reading.free_bytes <= max(before, after)
        return reading

    def test_reads_the_volume_free_figure(self, tmp_path):
        reading = self._free_around(tmp_path, lambda: read_host_disk(tmp_path, floor_bytes=123))
        assert reading.path == str(tmp_path)
        assert reading.floor_bytes == 123

    def test_a_missing_path_is_measured_at_its_nearest_existing_ancestor(self, tmp_path):
        reading = self._free_around(
            tmp_path, lambda: read_host_disk(tmp_path / 'a' / 'b', floor_bytes=0)
        )
        assert reading.path == str(tmp_path)
