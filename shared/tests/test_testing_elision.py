"""Contract tests for ``shared.testing_elision``: recognising a house-marked clip of a known text, count included."""

from __future__ import annotations

import pytest

from shared.elision import elide_at_word, elide_tail_at_word, elision_marker
from shared.testing_elision import ends_in_elided, starts_with_elided

TEXT = ' '.join(f'word{i}' for i in range(300))


class TestEndsInElided:
    def test_a_head_clip_of_the_text_ends_in_its_elision(self):
        assert ends_in_elided(elide_at_word(TEXT, 200), TEXT)

    def test_a_labelled_head_clip_of_the_text_ends_in_its_elision(self):
        assert ends_in_elided('Label: ' + elide_at_word(TEXT, 200), TEXT)

    def test_a_clip_of_a_string_the_text_ends_ends_in_its_elision(self):
        assert ends_in_elided(elide_at_word('Reason: ' + TEXT, 200), TEXT)

    @pytest.mark.parametrize('miscount', [-1, 1, 10])
    def test_a_miscounted_marker_is_not_an_elision(self, miscount):
        head = TEXT[:120]
        assert not ends_in_elided(head + elision_marker(len(TEXT) - 120 + miscount), TEXT)

    def test_a_marker_after_text_that_is_not_a_head_of_it_is_not_an_elision(self):
        assert not ends_in_elided('unrelated' + elision_marker(len(TEXT) - 9), TEXT)

    def test_the_whole_text_is_not_an_elision(self):
        assert not ends_in_elided(TEXT, TEXT)

    def test_a_tail_clip_does_not_end_in_an_elision(self):
        assert not ends_in_elided(elide_tail_at_word(TEXT, 200), TEXT)


class TestStartsWithElided:
    def test_a_tail_clip_of_the_text_starts_with_its_elision(self):
        assert starts_with_elided(elide_tail_at_word(TEXT, 200), TEXT)

    def test_a_tail_clip_followed_by_more_text_starts_with_its_elision(self):
        assert starts_with_elided(elide_tail_at_word(TEXT, 200) + ' (see report)', TEXT)

    @pytest.mark.parametrize('miscount', [-1, 1, 10])
    def test_a_miscounted_marker_is_not_an_elision(self, miscount):
        tail = TEXT[-120:]
        assert not starts_with_elided(elision_marker(len(TEXT) - 120 + miscount) + tail, TEXT)

    def test_the_whole_text_is_not_an_elision(self):
        assert not starts_with_elided(TEXT, TEXT)

    def test_a_head_clip_does_not_start_with_an_elision(self):
        assert not starts_with_elided(elide_at_word(TEXT, 200), TEXT)
