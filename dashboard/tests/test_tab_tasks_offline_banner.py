"""Asset-wiring tests for the Tasks tab's honest offline/degraded banner.

The banner DECISION is unit-tested as a pure function in
``dashboard/tests/js/tasks_offline_banner.test.mjs``, and the RENDER contract
belongs in that same node ``--test`` suite, against rendered output. This
module covers only the third thing neither of those can see: that the module
is actually reachable from the browser — served over the app, tagged in
``index.html`` exactly once, and evaluated before the JSX that calls its
global.

A pure module nobody loads is worse than no module: it passes its own suite
while the tab keeps rendering the old lie.

DELIBERATELY NOT HERE (removed under esc-3857-9): assertions that grep the
SOURCE TEXT of ``tab_tasks.jsx`` for identifiers, testids and exact JSX
spellings. Those test another file's code text rather than any behaviour:
they go vacuously green on a rename or a reflow while the regression they
name ships, and several could not fail at all. Every assertion below is a
structural fact about HTML this app serves. Do not reintroduce source greps
here — cover render behaviour in the node suite instead.
"""

from __future__ import annotations

import re

_BANNER_SRC = '/static/redux/tasks_offline_banner.js'


def _script_srcs(body: str) -> list[str]:
    """Every ``<script src=...>`` value in document order."""
    return re.findall(r'<script[^>]*\bsrc="([^"]+)"', body)


def test_banner_module_is_served(_client):
    """(a) the file is actually reachable, not merely present in the tree."""
    resp = _client.get(_BANNER_SRC)

    assert resp.status_code == 200
    assert 'tasksBannerNotices' in resp.text


def test_index_html_loads_the_banner_module_once(index_html_body):
    """(b) the script tag exists, exactly once."""
    banner = [s for s in _script_srcs(index_html_body) if s.startswith(_BANNER_SRC)]
    assert len(banner) == 1, f'expected exactly one {_BANNER_SRC} tag, got {banner}'


def test_banner_module_is_loaded_before_tab_tasks_jsx(index_html_body):
    """(c) a classic script must be evaluated before the JSX that calls it."""
    srcs = _script_srcs(index_html_body)

    banner_at = next(i for i, s in enumerate(srcs) if s.startswith(_BANNER_SRC))
    jsx_at = next(
        i for i, s in enumerate(srcs)
        if s.startswith('/static/redux/tab_tasks.jsx')
    )

    assert banner_at < jsx_at, (
        f'{_BANNER_SRC} is loaded at position {banner_at}, after tab_tasks.jsx '
        f'at {jsx_at} — its global would be undefined when the JSX runs'
    )

