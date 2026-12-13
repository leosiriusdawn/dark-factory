"""The one place a stage-1 table turns a site into F1's site, or keeps F1's refusal as a value (I19)."""

from __future__ import annotations

import pytest

from orchestrator.verify_cache.defect_filing import ChildReadSite, CodeSite
from orchestrator.verify_cache.stage1.anchors import (
    UnanchorableChildRead,
    UnanchorableCodeSite,
    child_read_site,
    code_site,
)


def test_an_anchor_f1_accepts_is_its_code_site() -> None:
    anchor = 'orchestrator/src/orchestrator/x.py::Thing.read'
    assert code_site(anchor) == CodeSite(anchor)


@pytest.mark.parametrize(
    'anchor',
    [
        'orchestrator/../x.py::f',
        'orchestrator/src/orchestrator/x.py::',
        'orchestrator/src/orchestrator/x.py::A::b',
        '/srv/conf.py',
    ],
    ids=['dot-dot-segment', 'no-member', 'two-separators', 'absolute'],
)
def test_an_anchor_f1_refuses_keeps_f1_s_refusal_as_its_reason(anchor: str) -> None:
    with pytest.raises(ValueError) as refused:
        CodeSite(anchor)
    site = code_site(anchor)
    assert isinstance(site, UnanchorableCodeSite)
    assert site.anchor == anchor
    assert site.refusal == str(refused.value)
    assert site.refusal in site.reason


def test_a_child_read_f1_accepts_is_its_child_read_site() -> None:
    assert child_read_site('cat', '~/.gitconfig') == ChildReadSite('cat', '~/.gitconfig')


def test_a_child_read_f1_refuses_keeps_f1_s_refusal_as_its_reason() -> None:
    with pytest.raises(ValueError) as refused:
        ChildReadSite('my tool', '/srv/x')
    site = child_read_site('my tool', '/srv/x')
    assert isinstance(site, UnanchorableChildRead)
    assert site == UnanchorableChildRead('my tool', '/srv/x', str(refused.value))
    assert site.refusal in site.reason
