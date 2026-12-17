"""The house elision marker and the word-safe cut it follows, shared by every package that clips text."""

from __future__ import annotations


def elision_marker(elided: int) -> str:
    return f'…[+{elided} chars elided]'


def word_boundary_head(text: str, budget: int) -> str:
    """At most ``budget`` chars of ``text``, backed up to the last word boundary unless that keeps half or less."""
    window = text[:budget]
    last_ws = next(
        (i for i in range(len(window) - 1, -1, -1) if window[i].isspace()),
        -1,
    )
    head = text[:last_ws] if last_ws > budget // 2 else window
    return head.rstrip()


def _budget_beside_marker(text: str, cap: int) -> int:
    """The chars of ``text`` a ``cap``-char clip keeps beside its marker, refusing a cap too small to hold the marker."""
    reserve = len(elision_marker(len(text)))
    budget = cap - reserve
    if budget < 1:
        raise ValueError(
            f'elision cap {cap} cannot hold the {reserve}-char elision marker '
            f'for a {len(text)}-char text'
        )
    return budget


def elide_at_word(text: str, cap: int) -> str:
    """``text`` if it fits ``cap``, else a word-boundary head plus the counted marker, the whole within ``cap``."""
    if len(text) <= cap:
        return text
    head = word_boundary_head(text, _budget_beside_marker(text, cap))
    return head + elision_marker(len(text) - len(head))


def word_boundary_tail(text: str, budget: int) -> str:
    """At most ``budget`` chars from the end of ``text``, advanced past the first word boundary unless that keeps half or less."""
    window = text[max(len(text) - budget, 0):]
    first_ws = next((i for i, ch in enumerate(window) if ch.isspace()), len(window))
    kept_after_ws = len(window) - first_ws - 1
    tail = window[first_ws + 1:] if kept_after_ws > budget // 2 else window
    return tail.lstrip()


def elide_tail_at_word(text: str, cap: int) -> str:
    """``text`` if it fits ``cap``, else the counted marker plus a word-boundary tail, the whole within ``cap``."""
    if len(text) <= cap:
        return text
    tail = word_boundary_tail(text, _budget_beside_marker(text, cap))
    return elision_marker(len(text) - len(tail)) + tail


def elide_middle_at_word(text: str, cap: int) -> str:
    """``text`` if it fits ``cap``, else a word-boundary head, the counted marker and a word-boundary tail, the whole within ``cap``."""
    if len(text) <= cap:
        return text
    budget = _budget_beside_marker(text, cap)
    tail = word_boundary_tail(text, budget // 2)
    head = word_boundary_head(text, budget - budget // 2)
    return head + elision_marker(len(text) - len(head) - len(tail)) + tail
