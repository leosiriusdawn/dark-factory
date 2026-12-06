"""How a reconciler records the outcome of an interceptor write it classified as rejected."""

from __future__ import annotations

__all__ = ['write_error_code']


def write_error_code(resp: object) -> str:
    """The stable aggregation code for an interceptor write classified as
    rejected via ``interceptor_write_succeeded``.

    ``error_type`` (a machine code, e.g. BacklogVerdict's
    ``ReconciliationBacklogExceeded``) is preferred over ``error`` (a
    rendered human message) so operators can aggregate journal rows and
    ``hints_skipped`` actions by equality -- task 1215.  Rejection shapes
    carrying neither key, and the non-dict shapes, collapse to
    ``'unknown'`` so a queryable code is always recorded.

    Sole owner of that precedence and that fallback: every classified
    interceptor write in reconciliation/targeted.py and
    reconciliation/cancel_backstop.py routes through here, and hand-rolled
    copies had already drifted apart on the fallback (task 4977 review).
    """
    code = (resp.get('error_type') or resp.get('error')) if isinstance(resp, dict) else None
    return str(code) if code else 'unknown'
