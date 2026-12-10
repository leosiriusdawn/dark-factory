"""The child tracer: every child process an observed test, wider fixture or module load starts runs
under ``strace`` behind a small preloaded shim, A7.2 "Child processes" of
plans/verify-result-cache-prd-a7-per-test.md (leaf O5).
"""
from __future__ import annotations
