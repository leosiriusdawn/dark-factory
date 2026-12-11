"""Rust sources that differ only in comments and doc attributes: the narrow merge gate's `.rs` predicate (task 11763)."""
from __future__ import annotations

import textwrap

import pytest

from orchestrator.rust_tokens import rust_comments_only


def _src(text: str) -> str:
    return textwrap.dedent(text).lstrip('\n')


_BASE = _src('''
    //! Crate docs.
    #![allow(dead_code)]

    use std::fmt;

    /// A thing.
    #[derive(Debug, Clone)]
    #[cfg(feature = "std")]
    pub struct Thing<'a> {
        name: &'a str, // the name
        count: u32,
    }

    /* A block comment. */
    impl<'a> Thing<'a> {
        pub fn new(name: &'a str) -> Self {
            let slash = '/';
            let quote = '\\'';
            let text = "a // b";
            let opener = "/* x";
            let raw = r#"// x"#;
            let hashes = r##"say "hi" "##;
            let bytes = br"\\";
            let ratio = 1.0;
            let path = fmt::Error;
            Thing { name, count: 42 }
        }
    }

    fn größe<'a>(x: &'a str) -> &'a str { x } // c
''')


def _edit(old: str, new: str) -> str:
    assert _BASE.count(old) == 1, old
    return _BASE.replace(old, new)


class TestCommentsOnly:

    @pytest.mark.parametrize(('old', 'new'), [
        ('// the name', '// the reworded name'),
        ('count: u32,\n', 'count: u32, // added\n'),
        ('name: &\'a str, // the name\n', 'name: &\'a str,\n'),
        ('/* A block comment. */', '/* A reworded block comment. */'),
        ('/* A block comment. */', '/* outer /* nested */ still outer */'),
        ('//! Crate docs.', '//! Reworded crate docs.'),
        ('/// A thing.\n', ''),
        ('/// A thing.\n', '/// A thing.\n/// More about it.\n'),
        ('/* A block comment. */', '/** A doc block. */'),
        ('//! Crate docs.\n', '/*! Inner doc block. */\n'),
        ('/// A thing.\n', '#[doc = "A thing."]\n'),
        ('/// A thing.\n', '#[doc(hidden)]\n'),
        ('//! Crate docs.\n', '#![doc = "x"]\n'),
        ('/// A thing.\n', '#[doc = concat!(\n    "a",\n    "]"\n)]\n'),
        ('        let slash', '  let slash'),
        ('Thing { name, count: 42 }', 'Thing {   name,\n count:  42 }'),
        ('// c', '// a changed comment after a lifetime'),
        ('fn größe', '/* über */ fn größe'),
    ])
    def test_a_comment_or_doc_edit_is_comments_only(self, old: str, new: str) -> None:
        assert rust_comments_only(_BASE, _edit(old, new)) is True

    def test_a_doc_attribute_with_a_changed_value_is_comments_only(self) -> None:
        base = '#[doc = "a"]\nfn f() {}\n'

        assert rust_comments_only(base, base.replace('"a"', '"b"')) is True

    def test_a_comment_is_a_separator(self) -> None:
        assert rust_comments_only('let x = a/*c*/b;\n', 'let x = a b;\n') is True

    def test_identical_inputs_are_comments_only(self) -> None:
        assert rust_comments_only(_BASE, _BASE) is True


class TestCodeChanged:

    @pytest.mark.parametrize(('old', 'new'), [
        ('count: u32', 'total: u32'),
        ('count: 42', 'count: 43'),
        ('-> Self', '-> Thing<\'a>'),
        ('"a // b"', '"a // c"'),
        ('"/* x"', '"/* y"'),
        ('r#"// x"#', 'r#"// y"#'),
        ('br"\\"', 'br"\\\\"'),
        ('r##"say "hi" "##', 'r##"say "ho" "##'),
        ("'/'", "'*'"),
        ("'\\''", "'\\\\'"),
        ('1.0', '1 . 0'),
        ('fmt::Error', 'fmt :: Error'),
        ('#[derive(Debug, Clone)]', '#[derive(Debug)]'),
        ('#[cfg(feature = "std")]', '#[cfg(feature = "alloc")]'),
    ])
    def test_a_code_edit_is_not_comments_only(self, old: str, new: str) -> None:
        assert rust_comments_only(_BASE, _edit(old, new)) is False

    def test_a_changed_char_literal_is_not_comments_only(self) -> None:
        assert rust_comments_only("let c = 'a';\n", "let c = 'b';\n") is False

    def test_removing_a_separating_comment_joins_tokens(self) -> None:
        assert rust_comments_only('let x = a/*c*/b;\n', 'let x = ab;\n') is False

    @pytest.mark.parametrize(('base', 'head'), [
        ('#[cfg_attr(feature = "x", doc = "a")]\nfn f() {}\n', '#[cfg_attr(feature = "x", doc = "b")]\nfn f() {}\n'),
        ('#[docs = "a"]\nfn f() {}\n', '#[docs = "b"]\nfn f() {}\n'),
        ('#[doc_cfg]\nfn f() {}\n', 'fn f() {}\n'),
        ('fn f() { let r#doc = 1; }\n', 'fn f() { let r#doc = 2; }\n'),
        ('fn f() { let r#doc = 1; }\n', 'fn f() { let r#dog = 1; }\n'),
    ])
    def test_an_attribute_whose_path_is_not_exactly_doc_is_code(self, base: str, head: str) -> None:
        assert rust_comments_only(base, head) is False


class TestLexingDoubt:

    @pytest.mark.parametrize('broken', [
        'fn f() {} /* never closed\n',
        'fn f() {} /* outer /* inner */ still open\n',
        'let s = "never closed;\n',
        'let s = r#"never closed"; \n',
        "let c = '\\n;\n",
    ])
    def test_an_unterminated_construct_on_either_side_is_not_comments_only(self, broken: str) -> None:
        assert rust_comments_only(broken, broken) is False
        assert rust_comments_only(broken, 'fn f() {}\n') is False
        assert rust_comments_only('fn f() {}\n', broken) is False

    def test_a_shebang_on_either_side_is_not_comments_only(self) -> None:
        shebang = '#!/usr/bin/env run-cargo-script\nfn main() {}\n'

        assert rust_comments_only(shebang, shebang) is False
        assert rust_comments_only(shebang, 'fn main() {}\n') is False
        assert rust_comments_only('fn main() {}\n', shebang) is False

    @pytest.mark.parametrize('other', ['#!', '', 'fn main() {}\n'])
    def test_a_bare_shebang_with_nothing_after_it_is_not_comments_only(self, other: str) -> None:
        assert rust_comments_only('#!', other) is False
        assert rust_comments_only(other, '#!') is False

    def test_an_inner_attribute_on_the_first_line_is_not_a_shebang(self) -> None:
        base = '#![allow(dead_code)]\nfn main() {} // a\n'

        assert rust_comments_only(base, base.replace('// a', '// b')) is True
