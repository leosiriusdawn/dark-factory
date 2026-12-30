"""Baseline allowlist for the silent-fallthrough-on-error lint gate.

The list is empty: every site the gate found has been fixed.  The gate FAILS on
any violation NOT in this list, so a new site is fixed (log the error at
WARNING or above, or re-raise it), not listed here.

An entry that must be added anyway tolerates one violation, and it also needs an
INV-12 declaration in tests/repo_guards/test_repo_guards_governed_lists.py.
This list's declaration was removed with its last entry.  Until a new one takes
its place, test_the_undeclared_silent_fallthrough_allowlist_is_empty there fails
on any entry.

Ratchet contract
----------------
- The integrity test asserts every entry here corresponds to a *real* current
  violation in the source tree.  When a violation is fixed, its entry becomes
  stale and the integrity test fails, forcing you to remove it.
- Every entry must carry a non-empty ``reason`` so the baseline is documented
  (non-silent), per the "loud escalation" directive.
- Entry keys are ``(relpath, qualname, content_hash)``; ``relpath`` is relative
  to the repository root and the file must exist; ``qualname`` must be a valid
  dotted Python identifier chain or the sentinel ``"<module>"``;
  ``content_hash`` is ``sha256(ast.unparse(node))[:12]`` — invariant under
  pure line-number drift and reindentation, changes on any edit to the handler.

Drift-resistance guarantee
--------------------------
Keys omit ``lineno`` entirely.  Pure line shifts (from edits above the site in
the same file) do not invalidate any entry.  Only a genuine change to the
exception handler or assignment (which alters the AST and therefore the hash)
causes a mismatch — forcing the entry to be re-blessed with the new hash.

Multiset ratchet
----------------
The gate uses ``collections.Counter`` subtraction, not set membership.
Duplicate keys (two byte-identical sites in the same function) are legitimate:
each copy in the tree must be matched by a copy here.
A full-tuple duplicate ``(relpath, qualname, content_hash, reason)`` is still
a copy-paste bug and is caught by the integrity test.

Entry schema
------------
Each entry is a 4-tuple:
  (relpath: str, qualname: str, content_hash: str, reason: str)

  relpath      : path relative to repo root (forward slashes)
  qualname     : enclosing function dotted name computed by the scanner
  content_hash : sha256(ast.unparse(node).encode())[:12] — 12 lowercase hex
                 chars; recompute with the scanner when the handler changes
  reason       : one-line non-empty human explanation; must not be blank
"""
from __future__ import annotations

# ---------------------------------------------------------------------------
# Baseline entries
# ---------------------------------------------------------------------------
# Format: (relpath, qualname, content_hash, reason)

ALLOWLIST_ENTRIES: list[tuple[str, str, str, str]] = []

# ---------------------------------------------------------------------------
# Derived lookup list (used by the gate test for multiset matching)
# ---------------------------------------------------------------------------

#: List of ``(relpath, qualname, content_hash)`` triples present in the baseline.
#: Used by test_silent_fallthrough_gate.py via reconcile_against_allowlist().
#: Duplicates are intentional — two byte-identical sites in one function share a
#: key, and each needs its own copy here so the Counter-based ratchet counts
#: them correctly.
ALLOWLIST_KEYS: list[tuple[str, str, str]] = [
    (relpath, qualname, content_hash)
    for relpath, qualname, content_hash, _reason in ALLOWLIST_ENTRIES
]
