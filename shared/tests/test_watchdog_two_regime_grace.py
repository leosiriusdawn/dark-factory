"""Contract C5: the watchdog's two-regime startup grace.

A session that has provably started but has not landed turn 1 may outlive
the plain startup grace up to ``server_error_startup_grace_secs``
(``plans/server-side-api-error-handling-prd.md`` §C5). Whether it has started
is the SESSION-TRANSCRIPT-MATERIALIZED predicate of
``docs/startup-completion-artifact-matrix.md`` §7, and every corpus row here
is λ's committed observation, materialised as a real config dir, one
destination per row.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import startup_completion_fixtures as scf

from shared.cli_invoke import TranscriptWatch, startup_complete_for_session
from shared.watchdog_bounds import KillRegime

_CORPUS = scf.load_startup_completion_corpus()


class TestTranscriptWatchStartupBound:
    def test_the_extension_is_unset_by_default(self) -> None:
        assert TranscriptWatch().server_error_startup_grace_secs is None

    def test_an_extension_below_the_grace_is_rejected_naming_both_values(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            TranscriptWatch(startup_grace_secs=0.5, server_error_startup_grace_secs=0.1)

        assert '0.5' in str(excinfo.value)
        assert '0.1' in str(excinfo.value)

    def test_an_extension_equal_to_the_grace_constructs(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.5, server_error_startup_grace_secs=0.5)

        assert watch.server_error_startup_grace_secs == 0.5

    @pytest.mark.parametrize('startup_complete', [None, False])
    def test_an_unproven_start_keeps_the_grace(self, startup_complete: bool | None) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.05, server_error_startup_grace_secs=0.2)

        assert watch.startup_bound(startup_complete=startup_complete) == (
            KillRegime.STARTUP_GRACE, 0.05,
        )

    def test_a_proven_start_gets_the_extension(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.05, server_error_startup_grace_secs=0.2)

        assert watch.startup_bound(startup_complete=True) == (
            KillRegime.SERVER_ERROR_STARTUP_GRACE, 0.2,
        )

    def test_a_proven_start_without_an_extension_keeps_todays_grace(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=120.0)

        assert watch.startup_bound(startup_complete=True) == (KillRegime.STARTUP_GRACE, 120.0)


class TestStartupCompleteForSession:
    def test_the_corpus_records_every_verdict(self) -> None:
        assert {row['expected_startup_complete'] for row in _CORPUS} >= {True, False, None}

    @pytest.mark.parametrize('row', _CORPUS, ids=lambda row: row['id'])
    def test_the_production_predicate_matches_the_recorded_verdict_and_the_reference(
        self, row: scf.StartupCompletionRow, tmp_path: Path,
    ) -> None:
        config_dir, session_id = scf.materialize_config_dir(row, tmp_path / row['id'])

        verdict = startup_complete_for_session(config_dir, session_id)

        assert verdict is row['expected_startup_complete']
        assert verdict is scf.evaluate_startup_completion_predicate(config_dir, session_id)
