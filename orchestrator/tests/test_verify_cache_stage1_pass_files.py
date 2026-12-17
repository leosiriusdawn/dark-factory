"""The stage-1 report's per-pass files: one ``<pass>.json`` per pass, kept while the store holds that pass."""

from __future__ import annotations

from pathlib import Path

from orchestrator.verify_cache.stage1.pass_files import pass_file, prune_pass_files

HELD = '20261209T030000-aaaaaa'
GONE = '20261201T030000-bbbbbb'


def test_a_pass_s_file_is_named_after_the_pass(tmp_path: Path) -> None:
    assert pass_file(tmp_path, HELD) == tmp_path / f'{HELD}.json'


def test_pruning_deletes_the_files_of_passes_not_held_and_leaves_the_rest(tmp_path: Path) -> None:
    for name in (HELD, GONE):
        pass_file(tmp_path, name).write_text('{}')
    other = tmp_path / 'notes.txt'
    other.write_text('not a pass file')

    prune_pass_files(tmp_path, {HELD})

    assert sorted(path.name for path in tmp_path.iterdir()) == sorted([f'{HELD}.json', 'notes.txt'])


def test_pruning_a_directory_that_does_not_exist_creates_nothing(tmp_path: Path) -> None:
    missing = tmp_path / 'missing'

    prune_pass_files(missing, {HELD})

    assert not missing.exists()
