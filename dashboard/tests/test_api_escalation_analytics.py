"""GET /api/v2/dashboard/escalation-analytics through the real app over a tmp archive.

The route's wrapped contract keys, its primary-root ordering, its tolerance
of malformed regime markers, and the corpus-cache rule it serves under: a
reached or partially scanned archive is served from cache, an unreached one
is not pinned for the TTL, and a new corpus generation is derived afresh.
Moved verbatim from test_tab_escalation_analytics.py, whose source-text
tests became render tests (dashboard/tests/js/render_escalation_analytics.test.mjs).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# GET /api/v2/dashboard/escalation-analytics — real config + tmp archive.
# Uses the module-level `client` fixture from conftest.py (function-scoped —
# a fresh TestClient/lifespan per test) so each test can point app.state.config
# at its own tmp project root, mirroring test_api_curator.py's _override_client
# idiom without needing a local helper.
#
# The route lives in dashboard.api.escalations beside /escalations, and both
# read the one escalation corpus. No autouse fixture clears its cache or the
# analytics memo: every route test here requests ``analytics_caches``.
# ---------------------------------------------------------------------------


@pytest.fixture()
def analytics_caches():
    """Clear the corpus cache and the analytics memo before and after the test."""
    from dashboard.api import escalations as escalation_routes
    from dashboard.data import escalation_corpus

    def _clear() -> None:
        escalation_corpus._corpus_cache_clear()
        escalation_routes._analytics_memo_clear()

    _clear()
    yield
    _clear()


def _write_esc(esc_dir: Path, esc: dict) -> None:
    """Write a minimal escalation dict as esc-*.json at the queue root.

    iter_all_escalation_paths only globs 'esc-*.json' (not '*.json') at the
    root tier (escalation.queue), so esc['id'] must start with 'esc-'.
    """
    esc_dir.mkdir(parents=True, exist_ok=True)
    (esc_dir / f"{esc['id']}.json").write_text(json.dumps(esc))


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _make_config(tmp_path: Path, *, known_project_roots: list[Path] | None = None):
    from dashboard.config import DashboardConfig

    return DashboardConfig(project_root=tmp_path, known_project_roots=known_project_roots or [])


def _analytics(client) -> dict:
    resp = client.get('/api/v2/dashboard/escalation-analytics')
    assert resp.status_code == 200
    return resp.json()['ESCALATION_ANALYTICS']


class TestEscalationAnalyticsRoute:
    """GET /api/v2/dashboard/escalation-analytics against the real app + a tmp archive."""

    def test_returns_wrapped_contract_keys(self, client, tmp_path, analytics_caches):
        """200 + ESCALATION_ANALYTICS wrapping the Seam-2 contract keys, and served_at."""
        now = datetime(2026, 7, 16, 18, 0, 0, tzinfo=UTC)
        esc_dir = tmp_path / 'data' / 'escalations'
        _write_esc(esc_dir, {
            'id': 'esc-t1-1', 'task_id': 't1', 'agent_role': 'implementer',
            'severity': 'blocking', 'category': 'cleanup_needed', 'summary': 'x',
            'timestamp': _iso(now - timedelta(days=1)),
            'status': 'resolved', 'level': 0,
            'resolved_at': _iso(now - timedelta(hours=1)),
            'resolved_by': 'interactive',
        })

        client.app.state.config = _make_config(tmp_path)

        resp = client.get('/api/v2/dashboard/escalation-analytics')

        assert resp.status_code == 200
        body = resp.json()
        assert 'ESCALATION_ANALYTICS' in body, (
            'route response missing the ESCALATION_ANALYTICS wrapper key — data.js '
            "applyKey('ESCALATION_ANALYTICS', body['ESCALATION_ANALYTICS']) needs it, "
            'matching the ESCALATIONS/CURATOR_STATE/SCHEDULER envelope precedent.'
        )
        assert isinstance(body['served_at'], str)
        analytics = body['ESCALATION_ANALYTICS']
        assert set(analytics) == {
            'generated_at', 'parse_failures', 'regime_markers', 'per_project',
            # The two archive-reach signals, and the only fields that can tell
            # an absent archive from an empty one: ``archives_present`` (all)
            # is the completeness diagnostic, ``archives_reached`` (any) is
            # the corpus cache's own cacheability fact.
            'archives_present', 'archives_reached',
            # The corpus' named views across every orchestrator queue.
            'views',
        }
        assert isinstance(analytics['generated_at'], str) and analytics['generated_at']
        assert analytics['archives_present'] is True
        assert analytics['archives_reached'] is True
        assert analytics['parse_failures'] == 0
        assert isinstance(analytics['regime_markers'], list)
        assert len(analytics['per_project']) == 1
        entry = analytics['per_project'][0]
        assert entry['project'] == tmp_path.name
        for views in (analytics['views'], entry['views']):
            assert set(views) == {'queue_pending', 'open_in_history'}
            assert all(
                datetime.fromisoformat(wired['as_of'])
                == datetime.fromisoformat(analytics['generated_at'])
                for wired in views.values()
            )

    def test_primary_root_ordered_first(self, client, tmp_path, analytics_caches):
        """per_project lists the primary project_root before known_project_roots."""
        primary = tmp_path / 'primary'
        secondary = tmp_path / 'secondary'
        (primary / 'data' / 'escalations').mkdir(parents=True)
        (secondary / 'data' / 'escalations').mkdir(parents=True)

        client.app.state.config = _make_config(primary, known_project_roots=[secondary])

        per_project = _analytics(client)['per_project']
        assert [p['project'] for p in per_project] == ['primary', 'secondary']

    def test_malformed_regime_markers_never_500s(self, client, tmp_path, monkeypatch,
                                                 analytics_caches):
        """Row 9 (endpoint level): a broken regime-markers file degrades loudly.

        Mirrors load_regime_markers' own fail-soft contract (step-1) but pins it
        through the real route: a corrupt markers file must never surface as a
        500 — only a counted parse_failures increment.
        """
        from dashboard.api.escalations import _analytics_memo_clear
        from dashboard.data import quality_markers

        (tmp_path / 'data' / 'escalations').mkdir(parents=True)
        client.app.state.config = _make_config(tmp_path)

        assert _analytics(client)['parse_failures'] == 0

        bad_markers = tmp_path / 'bad-regime-markers.yaml'
        bad_markers.write_text('date: [unclosed')
        monkeypatch.setattr(quality_markers, 'CURATED_MARKERS_PATH', bad_markers)
        _analytics_memo_clear()

        assert _analytics(client)['parse_failures'] >= 1


class TestEscalationAnalyticsCacheability:
    """The corpus cache is the one freshness authority; analytics derives from one generation.

    The route memoises its derivation per corpus GENERATION (queues + the
    walk's instant), so the ~10k-record aggregation and the pins fan-out are
    paid once per walk — and can never be served over a different walk than
    the one /escalations reads. Whether a walk is cached at all is the corpus
    cache's rule, asserted here through the route:

    * a walk that reached NO queue directory is served but not cached: it is
      O(1) to repeat (one negative stat per queue), while caching it would
      report an empty archive for a whole TTL after the volume mounts;
    * a PARTIAL walk IS cached. Measured 2026-08-01 against the unit's own
      ``DASHBOARD_KNOWN_PROJECT_ROOTS`` (9 roots), 2 roots have no
      ``data/escalations`` dir while the other 7 hold ~9.1k records, so a
      rule keyed on "every root reached" would cache nothing, ever;
    * unreadable files never gate caching: a corrupt record is permanent.

    The builder is spied on with ``wraps=``, so the real payload is served
    and the spy only counts derivations.
    """

    @staticmethod
    def _spy(monkeypatch) -> MagicMock:
        import dashboard.api.escalations as escalation_routes

        # SYNC, not AsyncMock: the route calls the builder through
        # asyncio.to_thread, which hands it a plain callable.
        build = MagicMock(wraps=escalation_routes.build_escalation_analytics)
        monkeypatch.setattr(escalation_routes, 'build_escalation_analytics', build)
        return build

    def test_a_reached_archive_is_served_from_cache(self, client, monkeypatch, tmp_path,
                                                    analytics_caches):
        """The ordinary walk is derived once per TTL."""
        (tmp_path / 'data' / 'escalations').mkdir(parents=True)
        client.app.state.config = _make_config(tmp_path)
        build = self._spy(monkeypatch)

        _analytics(client)
        _analytics(client)

        assert build.call_count == 1, f'expected 1 build call, got {build.call_count}'

    def test_a_partial_scan_is_still_cached(self, client, monkeypatch, tmp_path,
                                            analytics_caches):
        """THE regression test: one archive-less root must not defeat the cache.

        A real two-root config in the production shape — the primary root has
        ``data/escalations`` on disk, the secondary has never escalated and so
        has no such dir: the installed 9-root config in miniature.
        """
        primary = tmp_path / 'primary'
        secondary = tmp_path / 'secondary'
        (primary / 'data' / 'escalations').mkdir(parents=True)
        secondary.mkdir()

        client.app.state.config = _make_config(primary, known_project_roots=[secondary])
        build = self._spy(monkeypatch)

        _analytics(client)
        second = _analytics(client)

        assert second['archives_present'] is False
        assert build.call_count == 1, f'expected 1 build call, got {build.call_count}'

    def test_an_unreached_archive_is_not_pinned_for_the_ttl(self, client, monkeypatch,
                                                            tmp_path, analytics_caches):
        """A walk that reached nothing is re-walked every poll, so a new archive shows at once."""
        client.app.state.config = _make_config(tmp_path)
        build = self._spy(monkeypatch)

        first = _analytics(client)
        _write_esc(tmp_path / 'data' / 'escalations', {
            'id': 'esc-t1-1', 'task_id': 't1', 'agent_role': 'implementer',
            'severity': 'blocking', 'category': 'cleanup_needed', 'summary': 'x',
            'timestamp': '2026-07-15T18:00:00+00:00', 'status': 'pending', 'level': 0,
        })
        second = _analytics(client)

        assert first['archives_reached'] is False
        assert second['archives_reached'] is True
        assert second['per_project'][0]['views']['open_in_history']['value'] == 1
        assert build.call_count == 2, f'expected 2 build calls, got {build.call_count}'

    def test_a_new_corpus_generation_is_derived_afresh(self, client, monkeypatch, tmp_path,
                                                       analytics_caches):
        """The memo answers for one walk only: a new walk inside its TTL is re-derived."""
        from dashboard.data import escalation_corpus

        (tmp_path / 'data' / 'escalations').mkdir(parents=True)
        client.app.state.config = _make_config(tmp_path)
        build = self._spy(monkeypatch)

        first = _analytics(client)
        escalation_corpus._corpus_cache_clear()
        second = _analytics(client)

        assert second['generated_at'] != first['generated_at']
        assert build.call_count == 2, f'expected 2 build calls, got {build.call_count}'

    def test_parse_failures_alone_never_defeats_the_cache(self, client, monkeypatch,
                                                          tmp_path, analytics_caches):
        """A corrupt record is permanent; gating on it would re-walk on every poll, forever."""
        esc_dir = tmp_path / 'data' / 'escalations'
        esc_dir.mkdir(parents=True)
        (esc_dir / 'esc-bad-1.json').write_text('{not json')
        client.app.state.config = _make_config(tmp_path)
        build = self._spy(monkeypatch)

        _analytics(client)
        second = _analytics(client)

        assert second['parse_failures'] == 1
        assert build.call_count == 1, f'expected 1 build call, got {build.call_count}'

    def test_real_builder_partial_scan_is_cached_end_to_end(self, client, tmp_path,
                                                            analytics_caches):
        """The binding test: NO spy anywhere, real builder through the real route.

        ``generated_at`` is the corpus walk's instant, stamped from the live
        clock at microsecond resolution, so two GETs that return the SAME
        ``generated_at`` were served from ONE walk — a re-walk would carry a
        later stamp.
        """
        primary = tmp_path / 'primary'
        secondary = tmp_path / 'secondary'
        (primary / 'data' / 'escalations').mkdir(parents=True)
        secondary.mkdir()

        client.app.state.config = _make_config(primary, known_project_roots=[secondary])

        first = _analytics(client)
        second = _analytics(client)

        # The producer really does distinguish the two questions over a real tree.
        assert first['archives_present'] is False
        assert first['archives_reached'] is True
        # ...and the partial walk really is cached.
        assert second['generated_at'] == first['generated_at'], (
            'second GET walked again — a partial scan defeated the corpus cache'
        )
