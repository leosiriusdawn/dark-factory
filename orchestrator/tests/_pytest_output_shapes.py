"""Output shapes a real pytest session prints, shared by the offline lane's confirm tests (task 14066).

``CONFTEST_IMPORT_ERROR`` is what pytest 9.0.3 printed, reproduced first-hand
on 2026-12-15, when a conftest could not import a module: it exits 4 and
prints no FAILED or ERROR summary line, so
``orchestrator/src/orchestrator/verify.py::parse_pytest_failures`` names no
test. Both ``test_offline_lane_confirm.py`` and
``test_offline_lane_red_path_integration.py`` feed it to the lane; keeping one
copy here means a change to the reproduced shape reaches both.
"""

from __future__ import annotations

CONFTEST_IMPORT_ERROR: tuple[str, ...] = (
    "ImportError while loading conftest '/wt/fused-memory/tests/conftest.py'.",
    'tests/conftest.py:12: in <module>',
    '    import openai',
    "E   ModuleNotFoundError: No module named 'openai'",
)
