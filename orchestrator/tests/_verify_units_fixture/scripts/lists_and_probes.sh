#!/bin/sh
# Lists a directory, tests a file's executable bit and probes a path that is absent.
set -eu
ls crates > /dev/null
test -x scripts/reads_tracked.sh
test ! -e absent.txt
