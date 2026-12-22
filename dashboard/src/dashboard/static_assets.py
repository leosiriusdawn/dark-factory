"""The dashboard's cache policy for what it serves: never reuse a cached copy without asking.

The dashboard serves from the main checkout, where a merge changes assets
with no restart, so every response tells the browser to revalidate and
carries a validator it can revalidate against. Rationale:
plans/review-all-s22-dashboard-readers-and-aggregation-prd.md D11.
"""

from __future__ import annotations

import os

from starlette.responses import Response
from starlette.staticfiles import StaticFiles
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
