"""Rust source as a token stream with comments and doc attributes removed: the narrow merge gate's .rs predicate (rationale: docs/narrow-merge-gate.md)."""
from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from enum import StrEnum
from itertools import zip_longest

_RUST_WHITESPACE: frozenset[str] = frozenset('\t\n\v\f\r \u0085\u200e\u200f\u2028\u2029')
_RAW_STRING_PREFIXES: frozenset[str] = frozenset({'r', 'br', 'cr'})


class _LexDoubt(Exception):
    """The source cannot be tokenised with certainty, so no equivalence is claimed."""


class _TokenKind(StrEnum):
    WORD = 'word'
    LITERAL = 'literal'
    PUNCT = 'punct'
    SEP = 'sep'


@dataclass(frozen=True)
class _Token:
    kind: _TokenKind
    text: str


_SEP = _Token(_TokenKind.SEP, '')
_DOC_PATH = _Token(_TokenKind.WORD, 'doc')
_DOC_PATH_ENDS: frozenset[_Token] = frozenset(_Token(_TokenKind.PUNCT, char) for char in '=(]')


def _punct(char: str) -> _Token:
    return _Token(_TokenKind.PUNCT, char)


_HASH = _punct('#')
_BANG = _punct('!')
_OPEN_BRACKET = _punct('[')
_CLOSE_BRACKET = _punct(']')


class _Lookahead:
    """A token stream read on demand, indexable by position so an attribute can be looked ahead into."""

    def __init__(self, tokens: Iterator[_Token]) -> None:
        self._tokens = tokens
        self._read: list[_Token] = []

    def at(self, pos: int) -> _Token | None:
        while len(self._read) <= pos:
            token = next(self._tokens, None)
            if token is None:
                return None
            self._read.append(token)
        return self._read[pos]


def rust_comments_only(base_text: str, head_text: str) -> bool:
    """Whether two Rust sources differ only in comments, doc comments, `#[doc …]` attributes and the amount of whitespace.

    Both sides are lexed in step, so the first differing token ends the comparison.
    """
    try:
        return all(
            base == head
            for base, head in zip_longest(_comment_free_tokens(base_text), _comment_free_tokens(head_text))
        )
    except _LexDoubt:
        return False


def _comment_free_tokens(text: str) -> Iterator[_Token]:
    """*text*'s tokens with each run of whitespace, comments and doc attributes as one separator; raises on any lexing doubt."""
    _refuse_shebang(text)
    yield from _normalised(_without_doc_attributes(_Lookahead(_scan(text))))


def _refuse_shebang(text: str) -> None:
    if not text.startswith('#!'):
        return
    _, pos = _scan_separator(text, 2)
    if text[pos:pos + 1] != '[':
        raise _LexDoubt('shebang line')


def _scan(text: str) -> Iterator[_Token]:
    pos = 0
    while pos < len(text):
        token, pos = _next_token(text, pos)
        yield token


def _next_token(text: str, pos: int) -> tuple[_Token, int]:
    char = text[pos]
    if _separator_starts(text, pos):
        return _scan_separator(text, pos)
    if char == '"':
        return _scan_string(text, pos)
    if char == "'":
        return _scan_quote(text, pos)
    if _is_word_char(char):
        return _scan_word(text, pos)
    return _punct(char), pos + 1


def _is_word_char(char: str) -> bool:
    if char.isascii():
        return char.isalnum() or char == '_'
    return char not in _RUST_WHITESPACE


def _separator_starts(text: str, pos: int) -> bool:
    return text[pos] in _RUST_WHITESPACE or text.startswith(('//', '/*'), pos)


def _scan_separator(text: str, pos: int) -> tuple[_Token, int]:
    while pos < len(text) and _separator_starts(text, pos):
        if text[pos] in _RUST_WHITESPACE:
            pos += 1
        elif text.startswith('//', pos):
            newline = text.find('\n', pos)
            pos = len(text) if newline == -1 else newline
        else:
            pos = _block_comment_end(text, pos)
    return _SEP, pos


def _block_comment_end(text: str, pos: int) -> int:
    depth = 0
    while pos < len(text):
        if text.startswith('/*', pos):
            depth, pos = depth + 1, pos + 2
        elif text.startswith('*/', pos):
            depth, pos = depth - 1, pos + 2
            if depth == 0:
                return pos
        else:
            pos += 1
    raise _LexDoubt('unterminated block comment')


def _scan_string(text: str, pos: int) -> tuple[_Token, int]:
    cursor = pos + 1
    while cursor < len(text):
        if text[cursor] == '\\':
            cursor += 2
        elif text[cursor] == '"':
            return _Token(_TokenKind.LITERAL, text[pos:cursor + 1]), cursor + 1
        else:
            cursor += 1
    raise _LexDoubt('unterminated string')


def _scan_quote(text: str, pos: int) -> tuple[_Token, int]:
    """A char literal, or the `'` of a lifetime or label (its name follows as a WORD)."""
    if text[pos + 1:pos + 2] == '\\':
        return _scan_escaped_char(text, pos)
    if text[pos + 2:pos + 3] == "'" and text[pos + 1] not in "\n'":
        return _Token(_TokenKind.LITERAL, text[pos:pos + 3]), pos + 3
    return _punct("'"), pos + 1


def _scan_escaped_char(text: str, pos: int) -> tuple[_Token, int]:
    if text[pos + 2:pos + 3] in ('', '\n'):
        raise _LexDoubt('unterminated char literal')
    cursor = pos + 3
    while cursor < len(text) and text[cursor] not in "'\n":
        cursor += 1
    if text[cursor:cursor + 1] != "'":
        raise _LexDoubt('unterminated char literal')
    return _Token(_TokenKind.LITERAL, text[pos:cursor + 1]), cursor + 1


def _scan_word(text: str, pos: int) -> tuple[_Token, int]:
    end = _word_end(text, pos)
    word = text[pos:end]
    if word in _RAW_STRING_PREFIXES and _raw_string_opens(text, end):
        return _scan_raw_string(text, pos, end)
    if word == 'r' and text[end:end + 1] == '#' and end + 1 < len(text) and _is_word_char(text[end + 1]):
        end = _word_end(text, end + 1)
    return _Token(_TokenKind.WORD, text[pos:end]), end


def _word_end(text: str, pos: int) -> int:
    while pos < len(text) and _is_word_char(text[pos]):
        pos += 1
    return pos


def _raw_string_opens(text: str, pos: int) -> bool:
    while text[pos:pos + 1] == '#':
        pos += 1
    return text[pos:pos + 1] == '"'


def _scan_raw_string(text: str, start: int, prefix_end: int) -> tuple[_Token, int]:
    hashes = 0
    while text[prefix_end + hashes] == '#':
        hashes += 1
    closing = '"' + '#' * hashes
    close_at = text.find(closing, prefix_end + hashes + 1)
    if close_at == -1:
        raise _LexDoubt('unterminated raw string')
    end = close_at + len(closing)
    return _Token(_TokenKind.LITERAL, text[start:end]), end


def _without_doc_attributes(tokens: _Lookahead) -> Iterator[_Token]:
    pos = 0
    while (token := tokens.at(pos)) is not None:
        end = _doc_attribute_end(tokens, pos)
        if end is None:
            yield token
            pos += 1
        else:
            yield _SEP
            pos = end


def _doc_attribute_end(tokens: _Lookahead, pos: int) -> int | None:
    """The index after a `#[doc …]` / `#![doc …]` attribute starting at *pos*, or None when none starts there."""
    if tokens.at(pos) != _HASH:
        return None
    cursor = _skip_separator(tokens, pos + 1)
    if tokens.at(cursor) == _BANG:
        cursor = _skip_separator(tokens, cursor + 1)
    if tokens.at(cursor) != _OPEN_BRACKET:
        return None
    open_at = cursor
    cursor = _skip_separator(tokens, cursor + 1)
    if tokens.at(cursor) != _DOC_PATH:
        return None
    if tokens.at(_skip_separator(tokens, cursor + 1)) not in _DOC_PATH_ENDS:
        return None
    return _matching_bracket_end(tokens, open_at)


def _skip_separator(tokens: _Lookahead, pos: int) -> int:
    return pos + 1 if tokens.at(pos) == _SEP else pos


def _matching_bracket_end(tokens: _Lookahead, open_at: int) -> int | None:
    depth = 0
    pos = open_at
    while (token := tokens.at(pos)) is not None:
        if token == _OPEN_BRACKET:
            depth += 1
        elif token == _CLOSE_BRACKET:
            depth -= 1
            if depth == 0:
                return pos + 1
        pos += 1
    return None


def _normalised(tokens: Iterable[_Token]) -> Iterator[_Token]:
    """*tokens* with each run of separators as one, and none at either end."""
    started = separated = False
    for token in tokens:
        if token == _SEP:
            separated = started
            continue
        if separated:
            yield _SEP
        started, separated = True, False
        yield token
