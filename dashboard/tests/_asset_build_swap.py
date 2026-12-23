"""The suite's one way to run a test against an asset build of its own.

The app installs its :class:`~dashboard.asset_build.AssetBuild` when its
lifespan starts, so a test that drives ``/`` or ``/api/v2/dashboard/`` over a
temp tree swaps that build for its own while it runs and puts the original
back afterwards. :func:`installed_asset_build` is that swap and that restore.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from fastapi import FastAPI

from dashboard.asset_build import AssetBuild, app_asset_build, install_asset_build


@contextmanager
def installed_asset_build(app: FastAPI, build: AssetBuild) -> Iterator[AssetBuild]:
    """Install ``build`` on ``app`` for the ``with`` block, then restore the app's own.

    Enter it inside a running ``TestClient(app)``: before the lifespan has
    started there is no build of the app's own to restore.
    """
    original = app_asset_build(app)
    assert original is not None, 'no asset build installed: start the app lifespan (enter its TestClient) first'
    install_asset_build(app, build)
    try:
        yield build
    finally:
        install_asset_build(app, original)
