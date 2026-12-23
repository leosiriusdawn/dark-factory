"""The stage-1 report's filing limits and keying budgets, kept outside the stage1 package so reading them appends
nothing to sys.path.

The keying defaults bound the units one run keys, not its time: on the live store one unit can decode a whole observed
pass of 5 to 9.5 GB (measured for task 14431). The run's time is bounded by LANE_BOUND_SHARE.

Pinned by orchestrator/tests/test_verify_cache_stage1_cli_layering.py::test_importing_the_root_cli_leaves_the_stage1_package_unloaded_and_sys_path_unchanged."""

FILING_CAP = 10
FILE_EVERY_HOURS_DEFAULT = 24.0
KEY_UNITS_PER_RUN_DEFAULT = 8
LANDINGS_PER_RUN_DEFAULT = 50
KEY_FILES_PER_MODULE_DEFAULT = 8
LANE_BOUND_SHARE = 0.75
"""The share of git.offline_lane_run_timeout_secs, counted from the command's start, within which the report starts
work; the rest covers the module read under way at the deadline, the filing, printing and the record."""
