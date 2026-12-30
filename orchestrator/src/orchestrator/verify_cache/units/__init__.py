"""The test-unit cache: tests that each run in a process of their own, replayed when every
observation their recording made gives the same answer again
(plans/verify-result-cache-prd-a8-recorded-runs.md). Consumers import the submodules directly.

This checkout's root is appended to sys.path here, as stage1/__init__.py does, so the submodules
import the df_* root modules (the tracer, its write reader and the table of path kinds) plainly."""

import sys

from shared.project_layout import source_checkout

if (_CHECKOUT := str(source_checkout())) not in sys.path:
    sys.path.append(_CHECKOUT)
