"""Where the injected pytest plugin ``_df_defect_plugin`` is installed (plans/defect-tests-prd.md decision 19).

verify appends ``DEFECT_PLUGIN_DIR`` to a target test leg's ``PYTHONPATH`` so
that ``-p _df_defect_plugin`` imports there. This module sits beside the
directory it names, never inside it: that directory holds the plugin module
alone, so putting it on a target's path shadows nothing.

Every caller that injects the plugin (verify's test legs, the landing test
probe) takes the module name and the ``PYTHONPATH`` merge from here, so the
two cannot drift apart.
"""

from __future__ import annotations

import os
from pathlib import Path

DEFECT_PLUGIN_DIR = Path(__file__).parent / '_pytest_inject'

#: The injected pytest plugin's module name, as passed to ``-p``.
DEFECT_PLUGIN_MODULE = '_df_defect_plugin'


def pythonpath_with_defect_plugin(pythonpath: str | None) -> str:
    """Return *pythonpath* with ``DEFECT_PLUGIN_DIR`` appended last, once.

    MERGED, never assigned: a caller's own entries survive in their order, and
    the directory is added only when it is not already an entry.
    """
    plugin_dir = str(DEFECT_PLUGIN_DIR)
    if not pythonpath:
        return plugin_dir
    if plugin_dir in pythonpath.split(os.pathsep):
        return pythonpath
    return f'{pythonpath}{os.pathsep}{plugin_dir}'
