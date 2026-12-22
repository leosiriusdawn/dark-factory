"""Tolerated second spellings of a shared-leaf fact, keyed for the gate in test_shared_leaf_spellings.py.

The rule: a tracked non-test file spells a shared-leaf fact (a store path, the
landing-merge subject, a recon-stage prefix, a wire error code, the MCP
initialize handshake or the override-store DDL) outside its home module, and the
spelling is tolerated only until its owner repoints it at the home.

Each key is ``<relpath>::<family>::<literal>`` (shared_leaf_spellings_scan.py::finding_keys).
Its owner lives once, as a literal ``Debt`` disposition in the
``SHARED_LEAF_SPELLING_DEBT`` declaration in test_repo_guards_governed_lists.py,
which refuses a key without one. The owner's fix removes both.
"""

DEBT_SITES: tuple[str, ...] = ()
