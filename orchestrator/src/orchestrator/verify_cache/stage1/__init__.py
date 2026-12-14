"""The stage-1 report's modules, with this checkout's root appended to sys.path so they import df_* root modules plainly."""

import sys

from shared.project_layout import source_checkout

if (_CHECKOUT := str(source_checkout())) not in sys.path:
    sys.path.append(_CHECKOUT)
