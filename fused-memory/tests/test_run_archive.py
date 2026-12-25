"""Tests for recon_state/run_archive.py: where reconciliation run transcripts are archived."""

from __future__ import annotations

import logging
from pathlib import Path

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.recon_state.run_archive import announce_recon_archive_root, recon_archive_root


class TestReconArchiveRoot:
    """recon_archive_root: the one composition home for the recon archive root."""

    LOGGER = 'fused_memory.recon_state.run_archive'

    def test_composes_against_explore_codebase_root(self, tmp_path):
        cfg = ReconciliationConfig(explore_codebase_root=str(tmp_path))

        assert recon_archive_root(cfg) == (
            tmp_path / 'data' / 'orchestrator' / 'agent-transcripts'
        )

    def test_disabled_returns_none_and_creates_nothing(self, tmp_path):
        cfg = ReconciliationConfig(
            explore_codebase_root=str(tmp_path), transcript_archive_enabled=False,
        )

        assert recon_archive_root(cfg) is None
        assert list(tmp_path.iterdir()) == []

    def test_malformed_config_returns_none_and_warns(self, tmp_path, caplog):
        """A config regression disables archival loudly rather than raising on
        the recon dispatch path. ``object.__setattr__`` lands the value
        unvalidated, as an in-place ``apply_reload`` mutation does: no
        validate_assignment."""
        cfg = ReconciliationConfig(explore_codebase_root=str(tmp_path))
        object.__setattr__(cfg, 'transcript_archive_root', None)

        with caplog.at_level(logging.WARNING, logger=self.LOGGER):
            result = recon_archive_root(cfg)

        assert result is None
        warnings = [
            r for r in caplog.records
            if r.name == self.LOGGER and r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1, [r.getMessage() for r in warnings]

    def test_returns_a_path_not_a_string(self, tmp_path):
        cfg = ReconciliationConfig(explore_codebase_root=str(tmp_path))

        assert isinstance(recon_archive_root(cfg), Path)

    def _announced(self, caplog, cfg):
        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            announce_recon_archive_root(cfg)
        return [
            (r.levelno, r.getMessage())
            for r in caplog.records if r.name == self.LOGGER
        ]

    def test_announce_logs_an_absolute_root_at_info(self, tmp_path, caplog):
        cfg = ReconciliationConfig(explore_codebase_root=str(tmp_path))
        root = tmp_path / 'data' / 'orchestrator' / 'agent-transcripts'

        assert self._announced(caplog, cfg) == [
            (logging.INFO, f'recon transcript archive root: {root}'),
        ]
        assert list(tmp_path.iterdir()) == []

    def test_announce_warns_with_the_cwd_resolution_of_a_relative_root(
        self, tmp_path, monkeypatch, caplog
    ):
        """The shipped ``${PROJECT_ROOT:.}`` with PROJECT_ROOT unset."""
        monkeypatch.chdir(tmp_path)
        cfg = ReconciliationConfig(explore_codebase_root='.')

        [(level, message)] = self._announced(caplog, cfg)

        assert level == logging.WARNING
        assert str(tmp_path / 'data' / 'orchestrator' / 'agent-transcripts') in message
        assert list(tmp_path.iterdir()) == []

    def test_announce_reports_disabled(self, tmp_path, caplog):
        cfg = ReconciliationConfig(
            explore_codebase_root=str(tmp_path), transcript_archive_enabled=False,
        )

        assert self._announced(caplog, cfg) == [
            (logging.INFO, 'recon transcript archival: disabled'),
        ]
