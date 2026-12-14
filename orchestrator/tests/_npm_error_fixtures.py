"""npm error-line specimens shared by the verify tests.

Lives in ``_npm_error_fixtures.py`` (not ``conftest.py``) to follow the
``_xdist_crash_fixtures.py`` pattern: importable from any test file without
``sys.modules['conftest']`` collisions across subprojects.

Consumers: test_verify_classify.py (the classifier ladders) and
test_verify.py (``_extract_cause_hint``). Both pin the same grounded text so
the two npm-line readers cannot drift apart.

Provenance:

- ``PASSED_NPM_PARAM_ID_WITH_SETUP_ERRORS`` is a trimmed verbatim excerpt of
  solar-challenge-platform
  ``data/verify-logs/1462/attempt-1.__fallback__.test-20261119T083834_596439Z.log``
  (task 10905 incident). Each line is kept exactly as logged, trailing
  spaces included: a PASSED pytest parametrize id naming ``npm ERR!`` text,
  and two setup ERRORs whose real cause is a docker-create StallError.
- ``NPM10_ERROR_REPORT`` is npm 10.9.9's own error report, measured on the
  task-10905 host. The bare ``npm error`` line is deliberate.
"""

from __future__ import annotations

INCIDENT_STALL_E_LINE = (
    'E   solar_challenge_platform.validation.stall.StallError: docker create --name '
    'scp-context-probe-f585a9f125d9 scp-context-probe-f585a9f125d9 unused (pid 1595581) '
    'made no progress for 300s (last progress: (0, 0))'
)

_NPM_PARAM_NODE_ID = (
    'tests/ci/test_npm_audit.py::TestReadAdvisories::'
    'test_output_that_is_not_a_json_object_is_refused[npm ERR! oops]'
)

PASSED_NPM_PARAM_ID_WITH_SETUP_ERRORS = '\n'.join((
    '============================= test session starts ==============================',
    f'{_NPM_PARAM_NODE_ID} ',
    f'[gw9] [ 17%] PASSED {_NPM_PARAM_NODE_ID} ',
    '==================================== ERRORS ====================================',
    '__ ERROR at setup of test_the_build_context_carries_no_env_file_at_any_depth ___',
    'src/solar_challenge_platform/validation/stall.py:74: in wait_until',
    '    raise StallError(describe(), stall_seconds=stall_seconds, last_progress=last)',
    INCIDENT_STALL_E_LINE,
    '=========================== short test summary info ============================',
    'ERROR tests/validation/test_build_context.py::'
    'test_the_build_context_carries_no_env_file_at_any_depth',
    'ERROR tests/validation/test_build_context.py::'
    'test_the_build_context_carries_no_sqlite_database_at_any_depth',
    '= 10909 passed, 61 skipped, 2 xfailed, 45 warnings, 2 errors in 880.32s (0:14:40) =',
)) + '\n'

NPM10_ERROR_REPORT = (
    'npm error code ENOENT\n'
    'npm error syscall open\n'
    'npm error path /tmp/x/package.json\n'
    'npm error errno -2\n'
    'npm error enoent This is related to npm not being able to find a file.\n'
    'npm error enoent\n'
    'npm error Missing script: "nosuch"\n'
    'npm error\n'
    'npm error To see a list of scripts, run:\n'
    'npm error   npm run\n'
)
