"""The repo's one chars-per-token estimate."""


def estimate_tokens(text: str) -> int:
    """Rough token estimate: ~4 chars per token for mixed English/JSON."""
    return len(text) // 4
