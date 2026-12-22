"""Builders the legibility landing tests share: a target checkout seeded with
a codebook, and a quarantine that cannot be written.

Used by test_legibility_queue_landing.py, test_legibility_landing_route.py,
test_legibility_census.py and test_legibility_nightly.py, which never import
from one another. Free of pytest, like the fakes it builds on.
"""
from __future__ import annotations

from pathlib import Path

from config_reload_script_fakes import git, init_repo
from legibility import unlanded

CODEBOOK = 'docs/legibility/confusion-codebook.yaml'
SEED = b'entries: []\n'


def seeded_codebook_repo(tmp_path: Path) -> Path:
    """A target checkout with main checked out, tracking CODEBOOK as SEED."""
    checkout = init_repo(tmp_path)
    (checkout / CODEBOOK).parent.mkdir(parents=True)
    (checkout / CODEBOOK).write_bytes(SEED)
    git(checkout, 'add', CODEBOOK)
    git(checkout, 'commit', '-q', '-m', 'seed the codebook')
    return checkout


def block_quarantine(project_id: str) -> None:
    """Make only *project_id*'s quarantine unwritable: a regular file where
    its directory goes, so its mkdir raises while the rest of the state root
    stays writable."""
    blocker = unlanded.quarantine_root(project_id)
    blocker.parent.mkdir(parents=True, exist_ok=True)
    blocker.write_text('not a directory\n')
