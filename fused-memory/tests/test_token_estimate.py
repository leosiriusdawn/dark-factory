"""Tests for utils/token_estimate.py."""

from fused_memory.utils.token_estimate import estimate_tokens


def test_estimate_tokens():
    assert estimate_tokens('') == 0
    assert estimate_tokens('a' * 100) == 25
    assert estimate_tokens('a' * 4) == 1
