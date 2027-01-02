"""The fixture project's infra verify command, run as ``python3 infra.py SCRIPT...``.

It runs each named script from the checkout's root with ``sh``. In a test-unit cache session
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The calls) each is a unit of class infra, named
by its path and started under ``$DF_VERIFY_UNITS run``, and it always calls ``close``. It exits 1 when any
script failed. It uses the standard library only, as verify.py beside it does.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

CHECKOUT = Path(__file__).resolve().parent
POLICY = CHECKOUT / 'policy.toml'


def main(scripts: list[str]) -> int:
    client = os.environ.get('DF_VERIFY_UNITS')
    try:
        failed = [script for script in scripts if not _passed(client, script)]
    finally:
        if client:
            subprocess.run([client, 'close'], cwd=CHECKOUT)
    for script in failed:
        print(f'infra.py: {script} failed', file=sys.stderr)
    return 1 if failed else 0


def _passed(client: str | None, script: str) -> bool:
    under = [] if not client else [
        client, 'run', '--class', 'infra', '--unit', script, '--attempt', '1', '--policy', str(POLICY), '--',
    ]
    return subprocess.run([*under, 'sh', script], cwd=CHECKOUT).returncode == 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
