"""Tests for shared/src/shared/sysprompt_swap.py (task 4944).

A resumed dispatch is compared with its session's FIRST recorded dispatch by
the sysprompt_sha stamps on ``invocations`` rows.
"""

from __future__ import annotations

from shared.sysprompt_digest import sysprompt_sha
from shared.sysprompt_swap import CharterVerdict, SessionDispatch, check_resumes

SHA_A = sysprompt_sha('charter A')
SHA_B = sysprompt_sha('charter B')


def _dispatch(
    row_id: int,
    *,
    session_id: str | None = 'sess-1',
    resumed: bool = False,
    sha: str | None = SHA_A,
    role: str = 'architect',
    task_id: str | None = '42',
) -> SessionDispatch:
    return SessionDispatch(
        row_id=row_id,
        role=role,
        task_id=task_id,
        session_id=session_id,
        resumed=resumed,
        sysprompt_sha=sha,
        completed_at=f'2026-12-16T10:00:{row_id:02d}+00:00',
    )


def _verdicts(checks) -> list[tuple[int, CharterVerdict, str | None]]:
    return [(c.dispatch.row_id, c.verdict, c.expected_sha) for c in checks]


class TestCheckResumes:
    def test_resume_with_same_stamp_is_kept(self):
        checks = check_resumes(
            [_dispatch(1), _dispatch(2, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.KEPT, SHA_A)]

    def test_resume_with_different_stamp_is_swapped(self):
        checks = check_resumes(
            [_dispatch(1), _dispatch(2, resumed=True, sha=SHA_B)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.SWAPPED, SHA_A)]

    def test_every_resume_compares_with_first_dispatch_not_previous(self):
        # Passed out of row_id order: ordering must be by row_id.
        checks = check_resumes(
            [
                _dispatch(3, resumed=True, sha=SHA_B),
                _dispatch(2, resumed=True, sha=SHA_B),
                _dispatch(1, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [
            (2, CharterVerdict.SWAPPED, SHA_A),
            (3, CharterVerdict.SWAPPED, SHA_A),
        ]

    def test_resume_that_is_its_sessions_first_row_has_no_prior_dispatch(self):
        checks = check_resumes(
            [
                _dispatch(5, resumed=True, sha=SHA_A),
                _dispatch(9, resumed=True, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [
            (5, CharterVerdict.NO_PRIOR_DISPATCH, None),
            (9, CharterVerdict.KEPT, SHA_A),
        ]

    def test_unstamped_first_row_is_unstamped(self):
        checks = check_resumes(
            [_dispatch(1, sha=None), _dispatch(2, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.UNSTAMPED, None)]

    def test_unstamped_resume_is_unstamped(self):
        checks = check_resumes(
            [_dispatch(1, sha=SHA_A), _dispatch(2, resumed=True, sha=None)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.UNSTAMPED, SHA_A)]

    def test_resume_without_session_id(self):
        checks = check_resumes(
            [_dispatch(1, session_id=None, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(1, CharterVerdict.NO_SESSION_ID, None)]

    def test_fresh_rows_yield_no_check(self):
        assert check_resumes([_dispatch(1), _dispatch(2), _dispatch(3)]) == []

    def test_sessions_never_cross_pair(self):
        checks = check_resumes(
            [
                _dispatch(1, session_id='sess-X', sha=SHA_A),
                _dispatch(2, session_id='sess-Y', resumed=True, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.NO_PRIOR_DISPATCH, None)]

    def test_check_carries_the_dispatch(self):
        resumed = _dispatch(2, resumed=True, sha=SHA_B, role='reviewer')
        (check,) = check_resumes([_dispatch(1), resumed])
        assert check.dispatch == resumed


class TestCharterVerdict:
    def test_verified_is_true_for_exactly_kept_and_swapped(self):
        verified = {v for v in CharterVerdict if v.verified}
        assert verified == {CharterVerdict.KEPT, CharterVerdict.SWAPPED}

    def test_values(self):
        assert [v.value for v in CharterVerdict] == [
            'kept',
            'swapped',
            'no_prior_dispatch',
            'unstamped',
            'no_session_id',
        ]
