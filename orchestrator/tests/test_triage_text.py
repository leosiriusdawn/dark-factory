"""Contract tests for ``orchestrator.triage_text``: the named caps on the text a failure is triaged by."""

from __future__ import annotations

from os.path import commonprefix

import pytest
from shared.elision import elision_marker

from orchestrator.triage_text import (
    CAUSE_CHARS,
    DOCUMENT_CHARS,
    PASSAGE_CHARS,
    SUMMARY_CHARS,
    clip_cause,
    clip_document,
    clip_passage,
    clip_summary,
    tail_passage,
)

HEAD_CLIPS = [
    pytest.param(clip_summary, SUMMARY_CHARS, id='summary'),
    pytest.param(clip_cause, CAUSE_CHARS, id='cause'),
    pytest.param(clip_passage, PASSAGE_CHARS, id='passage'),
    pytest.param(clip_document, DOCUMENT_CHARS, id='document'),
]


def prose(length: int) -> str:
    sentence = 'verify leg failed: assertion error in test_widget_roundtrip. '
    return (sentence * (length // len(sentence) + 1))[:length]


def common_suffix(a: str, b: str) -> str:
    return commonprefix([a[::-1], b[::-1]])[::-1]


@pytest.mark.parametrize(('clip', 'cap'), HEAD_CLIPS)
@pytest.mark.parametrize('extra', [-1, 0])
def test_text_that_fits_its_cap_is_returned_unchanged(clip, cap, extra):
    text = prose(cap + extra)
    assert clip(text) == text


@pytest.mark.parametrize(
    ('clip', 'length'),
    [
        pytest.param(clip_summary, 450, id='summary-past-the-old-200'),
        pytest.param(clip_cause, 900, id='cause-past-the-old-120-160-200'),
        pytest.param(clip_passage, 3_500, id='passage-past-the-old-500'),
        pytest.param(clip_document, 35_000, id='document-past-the-old-4000'),
    ],
)
def test_lengths_the_old_caps_cut_now_survive_whole(clip, length):
    text = prose(length)
    assert clip(text) == text


@pytest.mark.parametrize(('clip', 'cap'), HEAD_CLIPS)
def test_over_cap_text_keeps_a_head_behind_the_counted_house_marker(clip, cap):
    text = prose(cap * 3)
    result = clip(text)
    head = commonprefix([result, text])
    assert len(result) <= cap
    assert head
    assert result == head + elision_marker(len(text) - len(head))


def test_tail_passage_keeps_the_end_behind_the_counted_house_marker():
    text = prose(PASSAGE_CHARS * 3) + ' FINAL-WORDS'
    result = tail_passage(text)
    tail = common_suffix(result, text)
    assert len(result) <= PASSAGE_CHARS
    assert tail.endswith('FINAL-WORDS')
    assert result == elision_marker(len(text) - len(tail)) + tail


def test_tail_passage_returns_text_that_fits_unchanged():
    text = prose(PASSAGE_CHARS)
    assert tail_passage(text) == text


def test_the_caps_order_summary_below_cause_below_passage_below_document():
    assert SUMMARY_CHARS < CAUSE_CHARS < PASSAGE_CHARS < DOCUMENT_CHARS
