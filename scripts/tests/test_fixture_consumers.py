"""Tests for fixture_consumers.py. Its callers skip on an empty selection, so
one that wrongly came back empty would go unseen there."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from fixture_consumers import module_consumers_of

_OWN_FILE = Path("test_own.py")


def _request_seeing(*items: SimpleNamespace) -> pytest.FixtureRequest:
    return cast(
        pytest.FixtureRequest,
        SimpleNamespace(
            node=SimpleNamespace(path=_OWN_FILE), session=SimpleNamespace(items=list(items)),
        ),
    )


def test_selects_only_this_files_items_that_use_the_fixture():
    consumer = SimpleNamespace(path=_OWN_FILE, fixturenames=["tmp_path", "corpus"])
    unrelated = SimpleNamespace(path=_OWN_FILE, fixturenames=["tmp_path"])
    without_fixtures = SimpleNamespace(path=_OWN_FILE)
    elsewhere = SimpleNamespace(path=Path("test_other.py"), fixturenames=["corpus"])

    request = _request_seeing(unrelated, consumer, without_fixtures, elsewhere)

    assert module_consumers_of(request, "corpus") == [consumer]


def test_a_session_narrowed_past_every_consumer_selects_none():
    unrelated = SimpleNamespace(path=_OWN_FILE, fixturenames=["tmp_path"])

    assert module_consumers_of(_request_seeing(unrelated), "corpus") == []
