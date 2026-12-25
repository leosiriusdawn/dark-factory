#!/usr/bin/env bash
# merge-deep-canary-predicate.sh -- entry point of the read-only deep
# merge-ahead canary health predicate (task eta1's before_done, kind=predicate).
# The contract (flags, window, legs, stdout, exit codes) lives in the module
# docstring of scripts/merge_deep_canary_predicate.py, which this execs.
set -euo pipefail
# -I is -E -P -s, and -P drops scripts/ from sys.path, so `import _checkout`
# (the binding to shared) could not resolve; -E -s keep the env/user-site isolation.
exec python3 -E -s "$(dirname "${BASH_SOURCE[0]}")/merge_deep_canary_predicate.py" "$@"
