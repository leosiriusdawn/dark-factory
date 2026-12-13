"""The stage-1 report's filing limits and keying budgets, kept outside the stage1 package so reading them appends
nothing to sys.path.

Pinned by orchestrator/tests/test_verify_cache_stage1_cli_layering.py::test_importing_the_root_cli_leaves_the_stage1_package_unloaded_and_sys_path_unchanged."""

FILING_CAP = 10
FILE_EVERY_HOURS_DEFAULT = 24.0
KEY_PAIRS_PER_RUN_DEFAULT = 8
LANDINGS_PER_RUN_DEFAULT = 50
KEY_FILES_PER_MODULE_DEFAULT = 8
