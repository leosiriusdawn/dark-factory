"""How often observe-run's due pass runs plain, without the observer, as the baseline for what observing
costs (plans/verify-result-cache-prd-a7-per-test.md A7.22).

Imports nothing from the verify_cache package, so the root CLI can give its option this default
without loading the observed pass, as it does stage1_report_limits.py's.
"""

PLAIN_EVERY_DEFAULT = 7

#: A plain_every that never runs a pass plain.
PLAIN_NEVER = 0


def checked_plain_every(every: int) -> int:
    """*every* when it is PLAIN_NEVER or at least 2; ValueError naming it otherwise."""
    if every == PLAIN_NEVER or every >= 2:
        return every
    if every == 1:
        raise ValueError('plain_every is 1: every pass would run plain and none would be observed; give 0 for never, or at least 2')
    raise ValueError(f'plain_every is {every}: give 0 for never, or at least 2')
