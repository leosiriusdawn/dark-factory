"""A scratch dir under /var/tmp for a test that needs the real landlock sandbox.

Every landlock cell grants /tmp and /dev writable, so a test proving that a
cell denies a write needs its tree somewhere else. /var/tmp is the usual
choice, and an agent sandbox may refuse writes there. As with a missing
landlock (``_landlock_required.py``), a host that arms
``DF_REQUIRE_SANDBOX_TESTS=1`` fails rather than skipping quietly.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest
from _landlock_required import ARMING_VAR

VAR_TMP_SKIP_REASON = '/var/tmp not writable in this sandbox'


def var_tmp_scratch_dir(prefix: str) -> Path:
    """A new resolved directory under /var/tmp, which the caller removes.

    An actual write attempt, so any OS refusal (EACCES from a sandbox, ENOENT,
    EROFS) skips the test, or fails it under ``DF_REQUIRE_SANDBOX_TESTS=1``.
    """
    try:
        return Path(tempfile.mkdtemp(prefix=prefix, dir='/var/tmp')).resolve()
    except OSError:
        pass
    if os.environ.get(ARMING_VAR) == '1':
        pytest.fail(
            f'{ARMING_VAR}=1 but {VAR_TMP_SKIP_REASON}: refusing to silently skip a '
            'real-kernel sandbox test.',
            pytrace=False,
        )
    pytest.skip(VAR_TMP_SKIP_REASON)
