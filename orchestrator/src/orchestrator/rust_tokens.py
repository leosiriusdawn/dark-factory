"""Rust source as a token stream with comments and doc attributes removed: the narrow merge gate's .rs predicate (rationale: docs/narrow-merge-gate.md)."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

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


def rust_comments_only(base_text: str, head_text: str) -> bool:
    """Whether two Rust sources differ only in comments, doc comments, `#[doc …]` attributes and the amount of whitespace."""
    try:
        return _comment_free_tokens(base_text) == _comment_free_tokens(head_text)
    except _LexDoubt:
        return False


def _comment_free_tokens(text: str) -> tuple[_Token, ...]:
    """*text*'s tokens with each run of whitespace, comments and doc attributes as one separator; raises on any lexing doubt."""
    _refuse_shebang(text)
    return _normalised(_without_doc_attributes(_scan(text)))


def _refuse_shebang(text: str) -> None:
    if not text.startswith('#!'):
        return
    pos = _scan_separator(text, 2)[1] if _separator_starts(text, 2) else 2
    if text[pos:pos + 1] != '[':
        raise _LexDoubt('shebang line')


def _scan(text: str) -> list[_Token]:
    tokens: list[_Token] = []
    pos = 0
    while pos < len(text):
        token, pos = _next_token(text, pos)
        tokens.append(token)
    return tokens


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


def _without_doc_attributes(tokens: Sequence[_Token]) -> list[_Token]:
    kept: list[_Token] = []
    pos = 0
    while pos < len(tokens):
        end = _doc_attribute_end(tokens, pos)
        if end is None:
            kept.append(tokens[pos])
            pos += 1
        else:
            kept.append(_SEP)
            pos = end
    return kept


def _doc_attribute_end(tokens: Sequence[_Token], pos: int) -> int | None:
    """The index after a `#[doc …]` / `#![doc …]` attribute starting at *pos*, or None when none starts there."""
    if tokens[pos] != _punct('#'):
        return None
    cursor = _skip_separator(tokens, pos + 1)
    if _token_at(tokens, cursor) == _punct('!'):
        cursor = _skip_separator(tokens, cursor + 1)
    if _token_at(tokens, cursor) != _punct('['):
        return None
    open_at = cursor
    cursor = _skip_separator(tokens, cursor + 1)
    if _token_at(tokens, cursor) != _DOC_PATH:
        return None
    if _token_at(tokens, _skip_separator(tokens, cursor + 1)) not in _DOC_PATH_ENDS:
        return None
    return _matching_bracket_end(tokens, open_at)


def _skip_separator(tokens: Sequence[_Token], pos: int) -> int:
    return pos + 1 if _token_at(tokens, pos) == _SEP else pos


def _token_at(tokens: Sequence[_Token], pos: int) -> _Token | None:
    return tokens[pos] if pos < len(tokens) else None


def _matching_bracket_end(tokens: Sequence[_Token], open_at: int) -> int | None:
    depth = 0
    for pos in range(open_at, len(tokens)):
        if tokens[pos] == _punct('['):
            depth += 1
        elif tokens[pos] == _punct(']'):
            depth -= 1
            if depth == 0:
                return pos + 1
    return None


def _normalised(tokens: Sequence[_Token]) -> tuple[_Token, ...]:
    collapsed: list[_Token] = []
    for token in tokens:
        if token == _SEP and collapsed and collapsed[-1] == _SEP:
            continue
        collapsed.append(token)
    start = 1 if collapsed[:1] == [_SEP] else 0
    end = len(collapsed) - 1 if len(collapsed) > start and collapsed[-1] == _SEP else len(collapsed)
    return tuple(collapsed[start:end])
