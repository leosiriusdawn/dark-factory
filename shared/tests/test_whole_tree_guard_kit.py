"""Contract of ``_whole_tree_guard.files_spelling``, on small ``src`` trees built for each test."""

from __future__ import annotations

from pathlib import Path

from _whole_tree_guard import SourceFile, files_spelling


def _write(tree: Path, relative: str, source: str) -> Path:
    path = tree / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding='utf-8')
    return path


def test_only_the_files_spelling_one_of_the_tokens_are_yielded(tmp_path: Path):
    tree = tmp_path / 'src'
    first = _write(tree, 'one.py', "KEY = 'alpha_token'\n")
    second = _write(tree, 'two.py', "KEY = 'beta_token'\n")
    _write(tree, 'zero.py', "KEY = 'neither'\n")
    _write(tree, 'notes.txt', 'alpha_token in a file that is not Python\n')

    found = list(files_spelling(('alpha_token', 'beta_token'), [tree]))

    assert found == [
        SourceFile(first, 'one', "KEY = 'alpha_token'\n"),
        SourceFile(second, 'two', "KEY = 'beta_token'\n"),
    ]


def test_each_file_is_named_as_it_imports_under_its_tree(tmp_path: Path):
    tree = tmp_path / 'src'
    package = _write(tree, 'alpha/__init__.py', '# token\n')
    nested = _write(tree, 'alpha/deep/mod.py', '# token, naïve\n')

    found = list(files_spelling(('token',), [tree]))

    assert found == [
        SourceFile(package, 'alpha', '# token\n'),
        SourceFile(nested, 'alpha.deep.mod', '# token, naïve\n'),
    ]


def test_trees_come_in_the_order_given_and_files_sorted_within_each(tmp_path: Path):
    late, early = tmp_path / 'z' / 'src', tmp_path / 'a' / 'src'
    for tree in (late, early):
        for name in ('second.py', 'first.py'):
            _write(tree, name, '# token\n')

    found = [file.path for file in files_spelling(('token',), [late, early])]

    assert found == [late / 'first.py', late / 'second.py', early / 'first.py', early / 'second.py']
