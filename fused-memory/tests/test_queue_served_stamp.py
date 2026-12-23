"""The served stamp's codec: every row that is not a stamp is refused by name.

plans/fm-cross-process-identity-exclusion-prd.md ε. ζ refuses a queue folder
whose ``served()`` is None, so a malformed ``served_by`` row must raise
ServedStampMalformed rather than read as "never served". The missing-field
cases are drawn from what ``to_json`` writes, and the round trip reads each
written stamp back, so a field added on one side of the codec and not the
other fails here rather than at ζ's read of a live folder.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest
from shared.process_identity import ProcessIdentity

from fused_memory.services.queue_served_stamp import ServedStamp, ServedStampMalformed

_STAMP = ServedStamp(
    process=ProcessIdentity(pid=4242, start_ticks=123456, boot_id='0f1e2d3c-boot', host='factory-host'),
    served_at=datetime(2026, 12, 15, 9, 30, tzinfo=UTC),
    data_dir='/srv/fused-memory/queue',
)


def _flat() -> dict[str, object]:
    """The flat fields ``to_json`` writes for :data:`_STAMP`."""
    return json.loads(_STAMP.to_json())


def _with(**changes: object) -> str:
    """:data:`_STAMP`'s JSON with *changes* laid over its fields."""
    return json.dumps({**_flat(), **changes}, sort_keys=True)


def _without(name: str) -> str:
    """:data:`_STAMP`'s JSON with the field *name* removed."""
    fields = _flat()
    del fields[name]
    return json.dumps(fields, sort_keys=True)


@pytest.mark.parametrize(('text', 'reason'), [
    pytest.param('{"pid": ', 'not JSON', id='not-json'),
    pytest.param('[]', 'not a JSON object', id='array'),
    pytest.param(_with(pid=True), "field 'pid' is bool", id='pid-bool'),
    pytest.param(_with(pid='1'), "field 'pid' is str", id='pid-string'),
    pytest.param(_with(served_at='2026-12-15T09:30:00'), 'timezone-aware', id='naive-served-at'),
    pytest.param(_with(served_at='yesterday'), 'isoformat', id='unparseable-served-at'),
    pytest.param(_with(data_dir='rel/path'), 'absolute path', id='relative-data-dir'),
    pytest.param(_with(pid=0), 'pid must be > 0', id='pid-zero'),
])
def test_a_malformed_row_is_refused_by_name(text: str, reason: str) -> None:
    with pytest.raises(ServedStampMalformed) as refused:
        ServedStamp.from_json(text)

    assert reason in refused.value.reason
    assert refused.value.text == text


@pytest.mark.parametrize('name', sorted(_flat()))
def test_a_row_missing_any_written_field_is_refused(name: str) -> None:
    with pytest.raises(ServedStampMalformed) as refused:
        ServedStamp.from_json(_without(name))

    assert refused.value.reason == f'missing field {name!r}'


@pytest.mark.parametrize('served_at', [
    pytest.param(_STAMP.served_at, id='utc'),
    pytest.param(datetime(2026, 12, 15, 15, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))), id='offset'),
])
def test_a_written_stamp_reads_back_equal(served_at: datetime) -> None:
    stamp = ServedStamp(process=_STAMP.process, served_at=served_at, data_dir=_STAMP.data_dir)

    assert ServedStamp.from_json(stamp.to_json()) == stamp


def test_the_written_row_is_flat_sorted_json_naming_the_pid() -> None:
    fields = _flat()

    assert list(fields) == sorted(fields)
    assert fields['pid'] == 4242
    assert all(isinstance(value, int | str) for value in fields.values())
