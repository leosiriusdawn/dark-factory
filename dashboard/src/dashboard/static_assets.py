"""The dashboard's cache policy for what it serves: never reuse a cached copy without asking.

The dashboard serves from the main checkout, where a merge changes assets
with no restart, so every response tells the browser to revalidate and
carries a validator it can revalidate against. Rationale:
plans/review-all-s22-dashboard-readers-and-aggregation-prd.md D11.
"""

from __future__ import annotations

import hashlib
import os

from starlette.datastructures import Headers
from starlette.responses import HTMLResponse, Response
from starlette.staticfiles import NotModifiedResponse, StaticFiles
from starlette.types import Scope

REVALIDATE_EVERY_LOAD = 'no-cache'
"""The ``Cache-Control`` value on everything the dashboard serves."""


class RevalidatingStaticFiles(StaticFiles):
    """``StaticFiles`` whose 200s and 304s both carry ``REVALIDATE_EVERY_LOAD``."""

    def file_response(
        self,
        full_path: str | os.PathLike[str],
        stat_result: os.stat_result,
        scope: Scope,
        status_code: int = 200,
    ) -> Response:
        response = super().file_response(full_path, stat_result, scope, status_code)
        response.headers['cache-control'] = REVALIDATE_EVERY_LOAD
        return response


def revalidating_page(html: str, request_headers: Headers) -> Response:
    """Serve a generated page under ``REVALIDATE_EVERY_LOAD``, validated by its own bytes.

    The ETag hashes exactly the bytes served, so it changes whenever anything
    that went into the page does. A request whose If-None-Match names it gets
    the same bodiless 304 StaticFiles sends for an unchanged file.
    """
    body = html.encode('utf-8')
    etag = f'"{hashlib.sha256(body).hexdigest()}"'
    page = HTMLResponse(body, headers={'cache-control': REVALIDATE_EVERY_LOAD, 'etag': etag})
    if _if_none_match_names(request_headers.get('if-none-match'), etag):
        return NotModifiedResponse(page.headers)
    return page


def _if_none_match_names(if_none_match: str | None, etag: str) -> bool:
    """Weak comparison, as ``StaticFiles.is_not_modified`` applies it: a ``W/`` prefix is ignored."""
    if not if_none_match:
        return False
    return etag in (tag.strip().removeprefix('W/') for tag in if_none_match.split(','))
