"""The stage-1 report's filing limits and keying budgets, kept outside the stage1 package so reading them appends
nothing to sys.path.

The keying defaults bound one report run's CPU. Measured 2026-12-13 over 3,000 tests in five modules with 9 trees to
key: about 250 CPU-s with a cold graph part cache and about 90 with a warm one. Re-measure before raising them.

Pinned by orchestrator/tests/test_verify_cache_stage1_cli_layering.py::test_importing_the_root_cli_leaves_the_stage1_package_unloaded_and_sys_path_unchanged."""

FILING_CAP = 10
FILE_EVERY_HOURS_DEFAULT = 24.0
KEY_UNITS_PER_RUN_DEFAULT = 8
LANDINGS_PER_RUN_DEFAULT = 50
KEY_FILES_PER_MODULE_DEFAULT = 8
