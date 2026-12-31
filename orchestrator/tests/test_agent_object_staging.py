"""Received objects, readable only once their bytes are proven (plans/remote-agent-workers-prd.md §3)."""

from __future__ import annotations

import hashlib
import os
import stat
from pathlib import Path

import pytest

from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import FaultCode, ProtocolViolation

_DATA = bytes(range(256)) * 4
_DIGEST = hashlib.sha256(_DATA).hexdigest()
_EMPTY = hashlib.sha256(b'').hexdigest()


def _staging(directory: Path, sizes: dict[str, int] | None = None) -> ObjectStaging:
    staging = ObjectStaging(directory)
    staging.expect({_DIGEST: len(_DATA)} if sizes is None else sizes)
    return staging


def _refused(staging: ObjectStaging, sha256: str, offset: int, data: bytes) -> FaultCode:
    with pytest.raises(ProtocolViolation) as refused:
        staging.add(sha256, offset, data)
    return refused.value.code


def _nothing_is_readable(staging: ObjectStaging, directory: Path) -> bool:
    with pytest.raises(LookupError):
        staging.path_of(_DIGEST)
    return staging.missing() == {_DIGEST} and not (directory / _DIGEST).exists()


def test_an_object_is_readable_when_its_last_byte_has_arrived_and_not_before(tmp_path: Path) -> None:
    staging = _staging(tmp_path)

    for offset in range(0, 1000, 500):
        staging.add(_DIGEST, offset, _DATA[offset:offset + 500])
        assert _nothing_is_readable(staging, tmp_path)
    staging.add(_DIGEST, 1000, _DATA[1000:])

    assert staging.missing() == frozenset()
    assert staging.path_of(_DIGEST).read_bytes() == _DATA
    assert os.listdir(tmp_path) == [_DIGEST]
    assert stat.S_IMODE(staging.path_of(_DIGEST).stat().st_mode) == 0o600


def test_a_transfer_cut_short_starts_over_on_another_connection(tmp_path: Path) -> None:
    _staging(tmp_path).add(_DIGEST, 0, _DATA[:700])
    again = _staging(tmp_path)

    assert _refused(again, _DIGEST, 700, _DATA[700:]) is FaultCode.BAD_ORDER
    again.add(_DIGEST, 0, _DATA[:300])
    again.add(_DIGEST, 0, _DATA[:400])
    again.add(_DIGEST, 400, _DATA[400:])

    assert again.path_of(_DIGEST).read_bytes() == _DATA
    assert _staging(tmp_path).missing() == frozenset()


def test_two_connections_sending_one_object_at_once_do_not_mix_their_bytes(tmp_path: Path) -> None:
    old, new = _staging(tmp_path), _staging(tmp_path)

    old.add(_DIGEST, 0, _DATA[:600])
    new.add(_DIGEST, 0, _DATA[:100])
    old.add(_DIGEST, 600, _DATA[600:])

    assert new.path_of(_DIGEST).read_bytes() == _DATA


@pytest.mark.parametrize('offset', [499, 501, 1024])
def test_a_chunk_that_is_not_the_next_one_is_refused(tmp_path: Path, offset: int) -> None:
    staging = _staging(tmp_path)
    staging.add(_DIGEST, 0, _DATA[:500])

    assert _refused(staging, _DIGEST, offset, b'x') is FaultCode.BAD_ORDER
    assert _nothing_is_readable(staging, tmp_path)


def test_an_object_nobody_expects_is_refused(tmp_path: Path) -> None:
    staging = _staging(tmp_path, {})

    assert _refused(staging, _DIGEST, 0, _DATA) is FaultCode.MISMATCHED_IDENTITY
    assert os.listdir(tmp_path) == []


def test_bytes_past_the_declared_size_are_refused_before_they_are_written(tmp_path: Path) -> None:
    staging = _staging(tmp_path)
    staging.add(_DIGEST, 0, _DATA[:1000])

    assert _refused(staging, _DIGEST, 1000, _DATA) is FaultCode.OVERSIZE
    assert _nothing_is_readable(staging, tmp_path)
    assert [path.stat().st_size for path in tmp_path.iterdir()] == [1000]


def test_an_object_with_other_bytes_is_refused_and_can_be_sent_again(tmp_path: Path) -> None:
    staging = _staging(tmp_path)

    assert _refused(staging, _DIGEST, 0, _DATA[:-1] + b'!') is FaultCode.MISMATCHED_IDENTITY
    assert _nothing_is_readable(staging, tmp_path)
    staging.add(_DIGEST, 0, _DATA)

    assert staging.path_of(_DIGEST).read_bytes() == _DATA


def test_a_finished_object_sent_again_changes_nothing(tmp_path: Path) -> None:
    staging = _staging(tmp_path)
    staging.add(_DIGEST, 0, _DATA)

    staging.add(_DIGEST, 0, b'other bytes')
    staging.add(_DIGEST, 77, b'other bytes')

    assert staging.path_of(_DIGEST).read_bytes() == _DATA
    assert os.listdir(tmp_path) == [_DIGEST]


def test_an_empty_object_needs_no_bytes(tmp_path: Path) -> None:
    staging = _staging(tmp_path, {_EMPTY: 0})

    assert staging.missing() == frozenset()
    assert staging.path_of(_EMPTY).read_bytes() == b''


def test_an_object_that_can_never_match_its_size_is_refused_at_once(tmp_path: Path) -> None:
    with pytest.raises(ProtocolViolation) as refused:
        _staging(tmp_path, {_DIGEST: 0})

    assert refused.value.code is FaultCode.MISMATCHED_IDENTITY


def test_an_object_whose_first_bytes_are_gone_is_not_published_as_its_last_ones(tmp_path: Path) -> None:
    staging = _staging(tmp_path)
    staging.add(_DIGEST, 0, _DATA[:700])
    [part] = tmp_path.iterdir()
    part.unlink()

    with pytest.raises(FileNotFoundError):
        staging.add(_DIGEST, 700, _DATA[700:])

    assert _nothing_is_readable(staging, tmp_path)


def test_only_the_parts_this_instance_was_receiving_are_discarded(tmp_path: Path) -> None:
    empty_too = {_DIGEST: len(_DATA), _EMPTY: 0}
    staging, another = _staging(tmp_path, empty_too), _staging(tmp_path)
    another.add(_DIGEST, 0, _DATA[:300])
    others_part = set(os.listdir(tmp_path)) - {_EMPTY}
    staging.add(_DIGEST, 0, _DATA[:700])

    staging.discard_unfinished()

    assert set(os.listdir(tmp_path)) == {_EMPTY, *others_part}
    staging.add(_DIGEST, 0, _DATA)
    assert staging.path_of(_DIGEST).read_bytes() == _DATA
