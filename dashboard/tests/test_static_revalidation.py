"""Every asset the dashboard serves makes the browser revalidate it on each load.

Boundary row 17 of plans/review-all-s22-dashboard-readers-and-aggregation-prd.md
(D11): a response from the ``/static`` mount or the ``/`` shell page carries
``Cache-Control: no-cache`` plus an ETag, so a browser asks again on every
load, gets a 304 while the bytes are unchanged, and gets the new bytes as soon
as they change.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.testclient import TestClient

from dashboard.asset_build import AssetBuild, app_asset_build, install_asset_build, tree_identity
from dashboard.static_assets import RevalidatingStaticFiles

pytestmark = pytest.mark.medium

_ASSET = '/static/redux/tabs.jsx'


# --- The /static mount -------------------------------------------------------


def test_a_static_asset_tells_the_browser_to_revalidate(_client) -> None:
    resp = _client.get(_ASSET)

    assert resp.status_code == 200
    assert resp.headers['cache-control'] == 'no-cache'
    assert resp.headers.get('etag')


def test_an_unchanged_asset_revalidates_to_304(_client) -> None:
    etag = _client.get(_ASSET).headers['etag']

    resp = _client.get(_ASSET, headers={'If-None-Match': etag})

    assert resp.status_code == 304
    assert resp.content == b''
    assert resp.headers['etag'] == etag
    assert resp.headers['cache-control'] == 'no-cache'


def test_a_changed_asset_reaches_a_browser_holding_the_old_validator(tmp_path: Path) -> None:
    asset = tmp_path / 'tabs.jsx'
    asset.write_text('const Tabs = () => null;\n')
    static = Starlette(routes=[Mount('/static', app=RevalidatingStaticFiles(directory=tmp_path))])

    with TestClient(static) as client:
        etag1 = client.get('/static/tabs.jsx').headers['etag']
        new_bytes = b'const Tabs = () => "merged since the last load";\n'
        asset.write_bytes(new_bytes)
        later = asset.stat().st_mtime + 10
        os.utime(asset, (later, later))

        resp = client.get('/static/tabs.jsx', headers={'If-None-Match': etag1})

    assert resp.status_code == 200
    assert resp.content == new_bytes
    assert resp.headers['etag'] != etag1
    assert resp.headers['cache-control'] == 'no-cache'


# --- The / shell page --------------------------------------------------------


def test_the_shell_page_tells_the_browser_to_revalidate(_client) -> None:
    resp = _client.get('/')

    assert resp.status_code == 200
    assert resp.headers['content-type'].startswith('text/html')
    assert resp.headers['cache-control'] == 'no-cache'
    assert resp.headers.get('etag')
    assert '<div id="root">' in resp.text


@pytest.mark.parametrize(
    'if_none_match',
    ['{etag}', 'W/{etag}', '"some-other-tag", {etag}'],
    ids=['exact', 'weak', 'comma-list'],
)
def test_an_unchanged_shell_page_revalidates_to_304(_client, if_none_match: str) -> None:
    etag = _client.get('/').headers['etag']

    resp = _client.get('/', headers={'If-None-Match': if_none_match.format(etag=etag)})

    assert resp.status_code == 304
    assert resp.content == b''
    assert resp.headers['etag'] == etag
    assert resp.headers['cache-control'] == 'no-cache'


def test_a_stale_validator_gets_the_full_shell_page(_client) -> None:
    current = _client.get('/')

    resp = _client.get('/', headers={'If-None-Match': '"not-the-current-page"'})

    assert resp.status_code == 200
    assert resp.text == current.text
    assert resp.headers['etag'] == current.headers['etag']


@pytest.fixture()
def build_tree(client, tmp_path: Path):
    from dashboard.app import app

    tree = tmp_path / 'redux'
    tree.mkdir()
    (tree / 'app.jsx').write_text('const App = () => null;\n')
    original = app_asset_build(app)
    assert original is not None
    install_asset_build(app, AssetBuild(tree, max_age_s=0))
    yield tree
    install_asset_build(app, original)


def test_the_shell_page_etag_follows_the_build_it_injects(client, build_tree: Path) -> None:
    etag1 = client.get('/').headers['etag']
    (build_tree / 'app.jsx').write_text('const App = () => "merged since the last load";\n')

    resp = client.get('/', headers={'If-None-Match': etag1})

    identity = tree_identity(build_tree)
    assert resp.status_code == 200
    assert resp.headers['etag'] != etag1
    assert identity is not None
    assert identity in resp.text
