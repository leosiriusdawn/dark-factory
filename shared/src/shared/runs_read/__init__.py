"""The shared runs.db read model: queries as values, three-state results.

Contract C5 of plans/review-all-s22-dashboard-readers-and-aggregation-prd.md.
``query`` holds the result types, ``RunsQuery`` and the executors; every
reader family has its own query module beside it (``events``,
``task_results``, ...), and ``fixture`` writes a runs.db for tests. Import from
the submodules: this package re-exports nothing, so a new family never edits
this file.
"""
