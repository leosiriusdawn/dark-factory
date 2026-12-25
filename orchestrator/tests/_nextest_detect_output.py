"""reify's numeric detect output and the ids reify's confirm spelled for it (task 14617).

An excerpt, copied verbatim, of the detect log of reify offline-lane pass
``legacy_numeric/20261218T180303-2b5d13`` (reify's ``data/orchestrator/offline-lane/``):
the ``test``-profile (debug) nextest run with its two TIMEOUTs, then the
``release`` run with its five, each with nextest's Summary re-list. Leading
whitespace is nextest's own.

``STARVED_CLEARED_IDS`` are the ids that pass's outcome record named as cleared,
in reify's confirm spelling (reify ``scripts/reify_verify/confirm.py`` module
docstring): a debug id carries `` (debug profile)``, a release id is bare. They
are spelled literally, independent of Dark Factory's
``orchestrator/src/orchestrator/offline_lane_nextest.py``, so a Dark Factory
spelling that disagrees with reify fails a test.
"""

from __future__ import annotations

DETECT_LINES: tuple[str, ...] = (
    '    Finished `test` profile [unoptimized + debuginfo] target(s) in 3m 33s',
    'info: using target runner `/home/leo/src/warm-lanes/worktrees/_offline-deep/.cargo/run-with-occt.sh` defined by `target.x86_64-unknown-linux-gnu.runner` within `/home/leo/src/warm-lanes/worktrees/_offline-deep/.cargo/config.toml`',
    '────────────',
    ' Nextest run ID 7541818c-d19d-4dfd-81f1-ffd95c0cdafd with nextest profile: default',
    '    Starting 41 tests across 8 binaries (1475 tests and 781 binaries skipped)',
    '        PASS [   3.505s] ( 1/41) reify-eval::tensegrity_t0a tensegrity_surfaces_emits_two_tagged_facets',
    '        SLOW [>2040.000s] (─────) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_thread_counts',
    ' TERMINATING [>2160.000s] (─────) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_repeated_runs',
    '     TIMEOUT [2165.393s] (40/41) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_repeated_runs',
    ' TERMINATING [>2160.000s] (─────) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_thread_counts',
    '     TIMEOUT [2167.954s] (41/41) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_thread_counts',
    '     Summary [2224.999s] 41 tests run: 39 passed (5 slow), 2 timed out, 1475 skipped',
    '     TIMEOUT [2165.393s] (40/41) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_repeated_runs',
    '     TIMEOUT [2167.954s] (41/41) reify-solver-elastic::determinism default_parallel_tolerance_equivalent_across_thread_counts',
    'error: test run failed',
    '    Finished `release` profile [optimized] target(s) in 3m 40s',
    'info: using target runner `/home/leo/src/warm-lanes/worktrees/_offline-deep/.cargo/run-with-occt.sh` defined by `target.x86_64-unknown-linux-gnu.runner` within `/home/leo/src/warm-lanes/worktrees/_offline-deep/.cargo/config.toml`',
    '────────────',
    ' Nextest run ID b6e2d8e4-e425-4d2d-965c-c951bf73b57b with nextest profile: default',
    '    Starting 134 tests across 8 binaries (1382 tests and 781 binaries skipped)',
    '        PASS [   2.633s] (  1/134) reify-eval::tensegrity_t0a tensegrity_ctor_carries_node_and_index_lists',
    '     TIMEOUT [2163.011s] ( 53/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_as_a_chain',
    '     TIMEOUT [2163.143s] ( 54/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_as_requests',
    '     TIMEOUT [2161.392s] ( 55/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_joined',
    '     TIMEOUT [2164.424s] ( 58/134) reify-eval-core::eval_core snapshot_function_wider::a_picker_leaving_an_arm_over_a_shape_walked_as_a_chain',
    '     TIMEOUT [2164.529s] ( 61/134) reify-eval-core::eval_core snapshot_function_wider::a_ring_that_an_input_opens_walked_as_a_chain',
    '     Summary [7473.526s] 134 tests run: 129 passed (48 slow), 5 timed out, 1382 skipped',
    '     TIMEOUT [2163.011s] ( 53/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_as_a_chain',
    '     TIMEOUT [2163.143s] ( 54/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_as_requests',
    '     TIMEOUT [2161.392s] ( 55/134) reify-eval-core::eval_core snapshot_function_wider::a_measure_over_a_shape_walked_joined',
    '     TIMEOUT [2164.424s] ( 58/134) reify-eval-core::eval_core snapshot_function_wider::a_picker_leaving_an_arm_over_a_shape_walked_as_a_chain',
    '     TIMEOUT [2164.529s] ( 61/134) reify-eval-core::eval_core snapshot_function_wider::a_ring_that_an_input_opens_walked_as_a_chain',
)
DETECT_TEXT = '\n'.join(DETECT_LINES)

STARVED_CLEARED_IDS: tuple[str, ...] = (
    'default_parallel_tolerance_equivalent_across_repeated_runs (debug profile)',
    'default_parallel_tolerance_equivalent_across_thread_counts (debug profile)',
    'snapshot_function_wider::a_measure_over_a_shape_walked_as_a_chain',
    'snapshot_function_wider::a_measure_over_a_shape_walked_as_requests',
    'snapshot_function_wider::a_measure_over_a_shape_walked_joined',
    'snapshot_function_wider::a_picker_leaving_an_arm_over_a_shape_walked_as_a_chain',
    'snapshot_function_wider::a_ring_that_an_input_opens_walked_as_a_chain',
)
