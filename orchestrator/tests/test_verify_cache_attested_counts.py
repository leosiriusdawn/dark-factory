"""A test leg the orchestrator cannot instrument attests its own test counts (task 11446)."""

from __future__ import annotations

import json
import logging

import pytest

from orchestrator.verify_cache import attested_counts
from orchestrator.verify_cache.attested_counts import (
    TEST_COUNTS_SCHEMA,
    AttestedCounts,
    read_attestation,
)

_WELL_FORMED = {'schema': TEST_COUNTS_SCHEMA, 'selected': 7, 'reported': 6}


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.levelno == logging.WARNING]


def test_a_well_formed_attestation_reads_its_counts_as_written(tmp_path):
    path = tmp_path / 'leg.xml.counts.json'
    path.write_text(json.dumps(_WELL_FORMED))

    assert read_attestation(path) == AttestedCounts(reported=6, selected=7)


def test_an_absent_attestation_reads_as_none_silently(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger=attested_counts.__name__):
        assert read_attestation(tmp_path / 'absent.counts.json') is None

    assert not _warnings(caplog)


@pytest.mark.defect('review:11446:cc0f1470218d')
@pytest.mark.parametrize('content', [
    pytest.param(b'not json {', id='not-json'),
    pytest.param(json.dumps([7, 6]).encode(), id='an-array'),
    pytest.param(json.dumps({'selected': 7, 'reported': 6}).encode(), id='missing-schema'),
    pytest.param(json.dumps({**_WELL_FORMED, 'schema': 'df.verify-test-counts/2'}).encode(), id='a-future-schema'),
    pytest.param(json.dumps({'schema': TEST_COUNTS_SCHEMA, 'selected': 7}).encode(), id='missing-reported'),
    pytest.param(json.dumps({**_WELL_FORMED, 'skipped': 1}).encode(), id='an-extra-key'),
    pytest.param(json.dumps({**_WELL_FORMED, 'selected': True}).encode(), id='a-bool-count'),
    pytest.param(json.dumps({**_WELL_FORMED, 'reported': '3'}).encode(), id='a-string-count'),
    pytest.param(json.dumps({**_WELL_FORMED, 'reported': 3.0}).encode(), id='a-float-count'),
    pytest.param(json.dumps({**_WELL_FORMED, 'selected': -1}).encode(), id='a-negative-count'),
    pytest.param(b'\xff\xfe{\x00}\x00', id='not-utf-8'),
    pytest.param(b'[' * 100_000 + b']' * 100_000, id='nested-past-the-recursion-limit'),
])
def test_a_malformed_attestation_reads_as_none_loudly(tmp_path, caplog, content):
    path = tmp_path / 'leg.xml.counts.json'
    path.write_bytes(content)

    with caplog.at_level(logging.WARNING, logger=attested_counts.__name__):
        assert read_attestation(path) is None

    [warning] = _warnings(caplog)
    assert str(path) in warning.getMessage()


def test_a_negative_count_is_refused_at_construction():
    with pytest.raises(ValueError, match=r'reported.*-1'):
        AttestedCounts(reported=-1, selected=0)
