#!/bin/sh
# Runs strace itself, so it uses ptrace: it passes untraced and fails under a tracer.
set -eu
strace -f -o /dev/null true
