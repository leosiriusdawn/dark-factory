"""uv package-index network-failure specimens shared by the verify tests.

Lives in ``_uv_index_failure_fixtures.py`` (not ``conftest.py``), following
``_npm_error_fixtures.py``: importable from any test file without
``sys.modules['conftest']`` collisions across subprojects.

Consumers: test_verify_classify.py (``classify_failure``, every ToolKind) and
test_verify_leg_classification.py (``classify_leg`` and ``run_verification``).

Every specimen is verbatim uv 0.11.6 output, glyphs, indents and wraps kept
byte-exact, with a trailing newline.

Provenance:

- ``INCIDENT_TYPE_LEG_OUTPUT`` is solar-challenge-platform
  ``data/verify-logs/460/attempt-1.__fallback__.type-20261214T002448_800856Z.log``
  (task 13904 incident, esc-460-5). The lint log of that attempt is
  byte-identical and the test log differs only in ``45.4s`` for ``47.6s``, so
  this one specimen stands for all three legs.
- The ``MEASURED_*`` specimens were measured on host leo-MS-7C35 for task
  13904 with ``UV_HTTP_RETRIES=1`` and an empty cache. Only the elapsed times
  vary between runs.

  - ``MEASURED_BUILD_REQUIRES_BLACKHOLE``: ``uv run`` of a project whose
    ``build-system.requires`` must be fetched from the blackholed index
    ``http://10.255.255.1/simple/`` with ``UV_HTTP_TIMEOUT=3``. miette
    rendering, URL on the fetch line, no client-error link.
  - ``MEASURED_DOWNLOAD_WRAPPED_URL``: ``uv run --locked`` downloading the
    locked ``six`` wheel with ``HTTPS_PROXY=http://127.0.0.1:9``. miette
    wraps at 80 columns, so both URLs land on ``│`` continuation lines.
  - ``MEASURED_RESOLVE_CONNECTION_REFUSED`` and
    ``MEASURED_RESOLVE_DNS_FAILURE``: ``uv run`` resolving the dependency
    ``six`` against ``http://127.0.0.1:9/simple/`` (refused) and
    ``https://pypi.invalid/simple/`` (DNS). anyhow ``Caused by:`` rendering.
"""

from __future__ import annotations

INCIDENT_TYPE_LEG_OUTPUT = (
    '   Building solar-challenge-platform @ file:///home/leo/src/solar-challenge-platform/.worktrees/460\n'
    '  × Failed to build `solar-challenge-platform @\n'
    '  │ file:///home/leo/src/solar-challenge-platform/.worktrees/460`\n'
    '  ├─▶ Failed to resolve requirements from `build-system.requires`\n'
    '  ├─▶ No solution found when resolving: `setuptools>=77.0.3`\n'
    '  ├─▶ Request failed after 3 retries in 47.6s\n'
    '  ├─▶ Failed to fetch: `https://pypi.org/simple/setuptools/`\n'
    '  ├─▶ error sending request for url (https://pypi.org/simple/setuptools/)\n'
    '  ├─▶ client error (Connect)\n'
    '  ╰─▶ operation timed out\n'
)

MEASURED_BUILD_REQUIRES_BLACKHOLE = (
    '   Building virt @ file:///tmp/13904-uvprobe/a\n'
    '  × Failed to build `virt @ file:///tmp/13904-uvprobe/a`\n'
    '  ├─▶ Failed to resolve requirements from `build-system.requires`\n'
    '  ├─▶ No solution found when resolving: `setuptools>=77.0.3`\n'
    '  ├─▶ Request failed after 1 retry in 7.5s\n'
    '  ├─▶ Failed to fetch: `http://10.255.255.1/simple/setuptools/`\n'
    '  ├─▶ error sending request for url (http://10.255.255.1/simple/setuptools/)\n'
    '  ╰─▶ operation timed out\n'
)

MEASURED_DOWNLOAD_WRAPPED_URL = (
    '  × Failed to download `six==1.17.0`\n'
    '  ├─▶ Request failed after 1 retry in 1.1s\n'
    '  ├─▶ Failed to fetch:\n'
    '  │   `https://files.pythonhosted.org/packages/b7/ce/149a00dd41f10bc29e5921b496af8b574d8413afcd5e30dfa0ed46c2cc5e/six-1.17.0-py2.py3-none-any.whl`\n'
    '  ├─▶ error sending request for url\n'
    '  │   (https://files.pythonhosted.org/packages/b7/ce/149a00dd41f10bc29e5921b496af8b574d8413afcd5e30dfa0ed46c2cc5e/six-1.17.0-py2.py3-none-any.whl)\n'
    '  ├─▶ client error (Connect)\n'
    '  ├─▶ tunnel error: failed to create underlying connection\n'
    '  ├─▶ tcp connect error\n'
    '  ╰─▶ Connection refused (os error 111)\n'
    '  help: `six` (v1.17.0) was included because `virt` (v0.1.0) depends on `six`\n'
)

MEASURED_RESOLVE_CONNECTION_REFUSED = (
    'error: Request failed after 1 retry in 1.7s\n'
    '  Caused by: Failed to fetch: `http://127.0.0.1:9/simple/six/`\n'
    '  Caused by: error sending request for url (http://127.0.0.1:9/simple/six/)\n'
    '  Caused by: client error (Connect)\n'
    '  Caused by: tcp connect error\n'
    '  Caused by: Connection refused (os error 111)\n'
)

MEASURED_RESOLVE_DNS_FAILURE = (
    'error: Request failed after 1 retry in 1.2s\n'
    '  Caused by: Failed to fetch: `https://pypi.invalid/simple/six/`\n'
    '  Caused by: error sending request for url (https://pypi.invalid/simple/six/)\n'
    '  Caused by: client error (Connect)\n'
    '  Caused by: dns error\n'
    '  Caused by: failed to lookup address information: Name or service not known\n'
)

UV_INDEX_FETCH_FAILURE_SPECIMENS: tuple[tuple[str, str], ...] = (
    ('incident_build_requires_connect_timeout', INCIDENT_TYPE_LEG_OUTPUT),
    ('build_requires_blackhole', MEASURED_BUILD_REQUIRES_BLACKHOLE),
    ('download_wrapped_url', MEASURED_DOWNLOAD_WRAPPED_URL),
    ('resolve_connection_refused', MEASURED_RESOLVE_CONNECTION_REFUSED),
    ('resolve_dns_failure', MEASURED_RESOLVE_DNS_FAILURE),
)
