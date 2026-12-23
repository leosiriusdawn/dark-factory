"""Wiring tests for the escalation-analytics endpoint + data.js registration.

Follows the source-assertion idiom established in test_tab_escalations.py:
static text checks against data.js. The route tests moved to
test_api_escalation_analytics.py.
"""

from __future__ import annotations

import re

from _jsx_source_helpers import (
    assert_script_loads_before,
    extract_df_data_block,
    extract_function_body,
    find_script_position,
    strip_js_comments,
)

# ---------------------------------------------------------------------------
# Helper: extract a named JS/JSX function body (brace-aware).
# Imported from `_jsx_source_helpers` — scopes token-presence checks to a
# specific function body rather than searching the entire file (which would
# give false confidence when a token appears in an unrelated context).
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# step-17: data.js registers the escalation-analytics endpoint
# ---------------------------------------------------------------------------


def test_data_js_registers_escalation_analytics_endpoint(data_js_body: str) -> None:
    """data.js must register /api/v2/dashboard/escalation-analytics -> ['ESCALATION_ANALYTICS'].

    The entry must be present in the static (unwindowed) section of endpointsFor,
    and the empty-defaults block must initialise ESCALATION_ANALYTICS with the
    Seam-2 contract shape: generated_at/parse_failures/regime_markers/per_project
    (so applyKey has a target before the first fetch resolves).
    """
    assert '/api/v2/dashboard/escalation-analytics' in data_js_body, (
        "data.js does not contain the literal URL '/api/v2/dashboard/escalation-analytics' — "
        'add it to the unwindowed entries in endpointsFor.'
    )
    assert (
        "'ESCALATION_ANALYTICS'" in data_js_body or '"ESCALATION_ANALYTICS"' in data_js_body
    ), (
        "data.js does not reference 'ESCALATION_ANALYTICS' — add it as the mapped key "
        "for '/api/v2/dashboard/escalation-analytics' in endpointsFor."
    )
    assert '/api/v2/dashboard/escalation-analytics?window=' not in data_js_body, (
        'escalation-analytics must stay unwindowed (no ?window= query param) — the '
        'frontend windows client-side over samples/flow_daily (per the PRD).'
    )
    seed_block = extract_df_data_block(data_js_body, 'ESCALATION_ANALYTICS')
    assert seed_block, (
        'data.js does not contain an `ESCALATION_ANALYTICS: { ... }` seed block — '
        'add the initializer to the window.DF_DATA assignment so applyKey has '
        'something to replace on each poll.'
    )
    for field_name in ('generated_at', 'parse_failures', 'regime_markers', 'per_project'):
        assert re.search(rf'\b{field_name}\s*:', seed_block), (
            f"ESCALATION_ANALYTICS seed missing key '{field_name}:' — "
            'add it to the window.DF_DATA ESCALATION_ANALYTICS initializer in data.js.'
        )


# ---------------------------------------------------------------------------
# task 2659 (delta) — tab_escalation_analytics.jsx UI wiring
# ---------------------------------------------------------------------------
#
# The tests below consume the served-asset fixtures (tab_analytics_jsx_body,
# app_jsx_body, shell_jsx_body, index_html_body) that now live in conftest.py
# and `extract_function_body` from _jsx_source_helpers (task 3549), plus the
# load-order helpers `find_script_position` and `assert_script_loads_before`,
# which are ALSO imported from _jsx_source_helpers rather than defined here:
# task 4881 retired the byte-identical copy this module and four others each
# carried, together with the `ScriptTagCollector` those two parse with (which
# is why it is not in this module's import list — nothing here calls it
# directly).  Their contract lives in
# test_jsx_source_helpers.py::TestScriptOrderHelpers.


# ---------------------------------------------------------------------------
# step-1 test: tab_escalation_analytics.jsx is served and exports the component
# ---------------------------------------------------------------------------


def test_tab_analytics_jsx_served_and_exports(_client) -> None:
    """GET /static/redux/tab_escalation_analytics.jsx returns 200 with the expected wiring.

    Asserts:
    (a) 200 HTTP status.
    (b) function EscalationAnalyticsTab( is declared.
    (c) exports ADDITIVELY via window.DF_TABS.EscalationAnalyticsTab = (not
        window.DF_TABS = {).
    (d) reads window.DF_DATA.ESCALATION_ANALYTICS (or an aliased DF.ESCALATION_ANALYTICS).
    (e) renders <ProjectGroup (subsection-per-project).
    (f) fold state is persisted via useOpenSet( referencing 'df.open.escanalytics'.

    (d)-(f) are scoped to the extracted `EscalationAnalyticsTab` function body
    via `extract_function_body`, and (c)'s export check requires the actual
    `=` assignment syntax rather than a bare dotted-path substring — this
    file's own header comment mentions "window.DF_TABS.EscalationAnalyticsTab"
    in prose, so an unscoped raw substring check would still pass even if the
    real wiring were deleted from the component.
    """
    resp = _client.get('/static/redux/tab_escalation_analytics.jsx')
    assert resp.status_code == 200, (
        f'Expected 200 for /static/redux/tab_escalation_analytics.jsx, got {resp.status_code}'
    )
    body = resp.text
    assert 'function EscalationAnalyticsTab(' in body, (
        'tab_escalation_analytics.jsx does not define `function EscalationAnalyticsTab(` — '
        'the component must be declared as a named function for the export to work.'
    )
    tab_body = extract_function_body(body, 'EscalationAnalyticsTab')
    # Additive export — must NOT clobber window.DF_TABS = {...} and must assign
    # EscalationAnalyticsTab. Requires the assignment's `=` (not just the
    # dotted path) so a prose mention in a comment cannot satisfy the check.
    assert re.search(
        r'window\.DF_TABS\.EscalationAnalyticsTab\s*=\s*EscalationAnalyticsTab\b', body
    ), (
        'tab_escalation_analytics.jsx does not set window.DF_TABS.EscalationAnalyticsTab — '
        'add `window.DF_TABS.EscalationAnalyticsTab = EscalationAnalyticsTab;` at the bottom '
        'of the file to export additively without clobbering the existing window.DF_TABS object.'
    )
    assert 'window.DF_TABS = {' not in body, (
        'tab_escalation_analytics.jsx clobbers window.DF_TABS = {...} — tabs.jsx already '
        'creates that object; this file must mutate it additively instead.'
    )
    # Reads ESCALATION_ANALYTICS data — scoped to the component body so a
    # token surviving only in a comment cannot produce a false pass.
    assert 'ESCALATION_ANALYTICS' in tab_body, (
        'EscalationAnalyticsTab does not reference ESCALATION_ANALYTICS — it should '
        'read window.DF_DATA.ESCALATION_ANALYTICS (or an alias like DF.ESCALATION_ANALYTICS) '
        'for its data source.'
    )
    # Renders ProjectGroup for subsection-per-project folding
    assert '<ProjectGroup' in tab_body, (
        'EscalationAnalyticsTab does not render <ProjectGroup — each project must be '
        'wrapped in a ProjectGroup from window.DF_SHELL for foldable sections.'
    )
    # Fold state persisted with the correct key
    assert 'useOpenSet(' in tab_body, (
        "EscalationAnalyticsTab does not call useOpenSet( — call persisted_state.js's "
        "useOpenSet with project ids and 'df.open.escanalytics'."
    )
    assert "'df.open.escanalytics'" in tab_body, (
        "EscalationAnalyticsTab does not reference the localStorage key "
        "'df.open.escanalytics' — pass it as the storageKey argument to useOpenSet so fold "
        'state is persisted.'
    )


# ---------------------------------------------------------------------------
# step-3 test: index.html registers tab_escalation_analytics.jsx in correct
# load order
# ---------------------------------------------------------------------------


def test_index_html_registers_tab_analytics_load_order(index_html_body: str) -> None:
    """index.html must include tab_escalation_analytics.jsx, loaded AFTER
    data.js, shell.jsx, and tabs.jsx and BEFORE app.jsx; and must be a classic
    synchronous script (no defer/async/type=module).

    Checks:
    (a) tab_escalation_analytics.jsx script tag exists.
    (b) Loads after data.js.
    (c) Loads after shell.jsx.
    (d) Loads after tabs.jsx.
    (e) Loads before app.jsx.
    (f) Not deferred/async/module.
    """
    _TAB_ANALYTICS_PREFIX = '/static/redux/tab_escalation_analytics.jsx'

    # (a) tab_escalation_analytics.jsx script tag must exist
    result = find_script_position(index_html_body, _TAB_ANALYTICS_PREFIX)
    assert result is not None, (
        f'No <script src="{_TAB_ANALYTICS_PREFIX}..."> tag found in index.html — '
        'add it after tab_escalations.jsx and before app.jsx.'
    )
    _, analytics_attrs = result

    # (f) Must be a classic synchronous script
    assert 'defer' not in analytics_attrs, (
        'tab_escalation_analytics.jsx script tag has defer= — remove it; classic '
        'synchronous scripts are required for Babel-standalone transpilation.'
    )
    assert 'async' not in analytics_attrs, (
        'tab_escalation_analytics.jsx script tag has async= — remove it.'
    )
    assert (analytics_attrs.get('type') or '').lower() in ('text/babel', ''), (
        'tab_escalation_analytics.jsx script must have type="text/babel" (or no type) — '
        f'got {analytics_attrs.get("type")!r}.'
    )

    # (b) Loads after data.js
    assert_script_loads_before(
        index_html_body,
        '/static/redux/data.js',
        _TAB_ANALYTICS_PREFIX,
        'data.js',
        'tab_escalation_analytics.jsx',
        'data.js must load before tab_escalation_analytics.jsx so window.DF_DATA is seeded.',
    )

    # (c) Loads after shell.jsx
    assert_script_loads_before(
        index_html_body,
        '/static/redux/shell.jsx',
        _TAB_ANALYTICS_PREFIX,
        'shell.jsx',
        'tab_escalation_analytics.jsx',
        'shell.jsx must load before tab_escalation_analytics.jsx so window.DF_SHELL is available.',
    )

    # (d) Loads after tabs.jsx
    assert_script_loads_before(
        index_html_body,
        '/static/redux/tabs.jsx',
        _TAB_ANALYTICS_PREFIX,
        'tabs.jsx',
        'tab_escalation_analytics.jsx',
        'tabs.jsx must load before tab_escalation_analytics.jsx so window.DF_TABS is available to mutate.',
    )

    # (e) Loads before app.jsx
    assert_script_loads_before(
        index_html_body,
        _TAB_ANALYTICS_PREFIX,
        '/static/redux/app.jsx',
        'tab_escalation_analytics.jsx',
        'app.jsx',
        'tab_escalation_analytics.jsx must load before app.jsx so EscalationAnalyticsTab is set on window.DF_TABS.',
    )


# ---------------------------------------------------------------------------
# step-5 test: app.jsx wires the esc-analytics tab
# ---------------------------------------------------------------------------


def test_app_jsx_wires_analytics_tab(app_jsx_body: str) -> None:
    """app.jsx must destructure EscalationAnalyticsTab from window.DF_TABS,
    add an 'esc-analytics' tab entry, handle it in renderTab, and give it a
    toolbarConfig entry.

    Asserts four structural wiring contracts:
    (a) EscalationAnalyticsTab is destructured from window.DF_TABS.
    (b) tabs[] contains an entry with id 'esc-analytics' and label 'Analytics'.
    (c) renderTab switch has a `case 'esc-analytics':` branch returning
        <EscalationAnalyticsTab projectFilter={projects} />.
    (d) toolbarConfig has an 'esc-analytics' entry.

    That the tab carries no global window chip (it owns its own client-side
    7d/28d toggle) is no longer a source grep here: it is executed by
    dashboard/tests/js/window_chip.test.mjs (b), which asserts esc-analytics
    has no window_chip.js::TAB_WINDOWS entry and windowForTab leaves the
    window alone on it.
    """
    # (a) EscalationAnalyticsTab destructured from window.DF_TABS
    assert re.search(
        r'const\s*\{[^}]*EscalationAnalyticsTab[^}]*\}\s*=\s*window\.DF_TABS', app_jsx_body
    ), (
        'app.jsx does not destructure EscalationAnalyticsTab from window.DF_TABS — add '
        '`EscalationAnalyticsTab` to the `const { ... } = window.DF_TABS;` destructure.'
    )
    # (b) tabs[] entry
    assert "id: 'esc-analytics'" in app_jsx_body, (
        "app.jsx tabs array does not contain an entry with `id: 'esc-analytics'` — "
        "add `{ id: 'esc-analytics', label: 'Analytics' }` to the tabs array."
    )
    assert re.search(r"id:\s*'esc-analytics'[^}]*label:\s*'Analytics'", app_jsx_body), (
        "app.jsx tabs array entry for 'esc-analytics' does not have `label: 'Analytics'` — "
        "add `{ id: 'esc-analytics', label: 'Analytics' }` to the tabs array."
    )
    # (c) renderTab switch case
    assert "case 'esc-analytics':" in app_jsx_body, (
        "app.jsx renderTab switch does not have `case 'esc-analytics':` — add the case "
        'branch to render <EscalationAnalyticsTab projectFilter={projects} />.'
    )
    assert re.search(
        r"case 'esc-analytics':\s*return\s*<EscalationAnalyticsTab\s+projectFilter=\{projects\}",
        app_jsx_body,
    ), (
        "app.jsx renderTab `case 'esc-analytics':` does not return "
        '<EscalationAnalyticsTab projectFilter={projects} /> — add it.'
    )
    # (d) toolbarConfig esc-analytics entry
    parts = app_jsx_body.split('toolbarConfig')
    assert len(parts) > 1 and "'esc-analytics'" in parts[1], (
        "app.jsx toolbarConfig does not have an 'esc-analytics' entry — add "
        "`'esc-analytics': { showAgents: false, search: false }` to toolbarConfig."
    )


# ---------------------------------------------------------------------------
# step-7 test: shell.jsx registers the analytics rail entry + glyph
# ---------------------------------------------------------------------------


def test_shell_jsx_registers_analytics_rail_and_glyph(shell_jsx_body: str) -> None:
    """shell.jsx must include a Rail item with id 'esc-analytics' and a Glyph
    case 'esc-analytics'.

    Asserts only the routing-relevant id and glyph-key wiring.  Cosmetic
    fields (label, SVG path data) are intentionally omitted — they can be
    renamed without breaking the routing.
    """
    assert "id: 'esc-analytics'" in shell_jsx_body, (
        "shell.jsx Rail items array does not contain an entry with "
        "`id: 'esc-analytics'` — add the analytics item to the Rail items array."
    )
    assert "case 'esc-analytics':" in shell_jsx_body, (
        "shell.jsx Glyph switch does not have a `case 'esc-analytics':` branch — "
        'add an esc-analytics case returning a simple stroke SVG.'
    )


# ---------------------------------------------------------------------------
# step-9 test: cross-cutting foundation — window toggle, slice helper,
# parse_failures chip, regime-marker overlay
# ---------------------------------------------------------------------------


def test_tab_analytics_window_toggle_and_crosscutting(tab_analytics_jsx_body: str) -> None:
    """tab_escalation_analytics.jsx must have the cross-cutting foundation every
    panel (Origin/Lifespan/Workflow) builds on:

    (a) EscalationAnalyticsTab renders a `<Segmented` window toggle with
        '7d'/'28d'/'all' options, default '28d', persisted via
        `usePersistedState('df.escanalytics.window', '28d')`.
    (b) A `windowCutoffDate`/`sliceDailyByWindow` helper pair anchors window
        slicing to the payload's `generated_at` — NOT the browser clock
        (`Date.now`).
    (c) A `parse_failures` warning chip, rendered only when `> 0`.
    (d) The payload's real `regime_markers` data is read (not just the
        empty-defaults literal). That every time chart draws it through
        charts.jsx::MarkedChart is a render test, in
        js/jsx_render_quality.test.mjs.
    """
    body = tab_analytics_jsx_body

    # (a) Window toggle, scoped to EscalationAnalyticsTab's own body.
    tab_body = extract_function_body(body, 'EscalationAnalyticsTab')
    assert re.search(
        r"usePersistedState\(\s*['\"]df\.escanalytics\.window['\"]\s*,\s*['\"]28d['\"]\s*\)",
        tab_body,
    ), (
        "EscalationAnalyticsTab does not call "
        "usePersistedState('df.escanalytics.window', '28d') — the window toggle "
        'must default to 28d and persist under that key.'
    )
    assert '<Segmented' in tab_body, (
        'EscalationAnalyticsTab does not render a <Segmented toggle for the '
        '7d/28d/all window control.'
    )
    for option in ("'7d'", "'28d'", "'all'"):
        assert option in tab_body, (
            f'EscalationAnalyticsTab window Segmented is missing the {option} option.'
        )

    # (c) parse_failures warning chip, guarded by > 0, also in the tab body.
    assert re.search(r'analytics\.parse_failures\s*>\s*0', tab_body), (
        'EscalationAnalyticsTab does not guard a parse_failures warning chip with '
        '`analytics.parse_failures > 0` — add one so a corrupt-archive count is '
        'surfaced loudly (INV-4) instead of silently.'
    )

    # (b) Client-side window-slice helpers, anchored to generated_at.
    assert 'function windowCutoffDate(' in body, (
        'tab_escalation_analytics.jsx does not define `function windowCutoffDate(` — '
        'add the helper that computes the window cutoff relative to generated_at.'
    )
    cutoff_body = extract_function_body(body, 'windowCutoffDate')
    assert 'generatedAt' in cutoff_body, (
        'windowCutoffDate does not reference its generatedAt parameter — the window '
        'cutoff must be anchored to the payload clock, not the browser clock.'
    )
    assert 'Date.now(' not in cutoff_body, (
        'windowCutoffDate calls Date.now() — window slicing must be anchored to the '
        "payload's generated_at, immune to browser-clock skew, not the live clock."
    )
    assert 'function sliceDailyByWindow(' in body, (
        'tab_escalation_analytics.jsx does not define `function sliceDailyByWindow(` — '
        'add the helper that filters date-keyed daily buckets down to the active window.'
    )

    # (d) The regime_markers field is read off the payload.
    assert re.search(r'\.regime_markers\b', body), (
        'tab_escalation_analytics.jsx never dot-references `.regime_markers` off the '
        'analytics payload — the marker overlay must be fed the real '
        'analytics.regime_markers data, not just the empty-defaults literal.'
    )


# ---------------------------------------------------------------------------
# step-11 test: Origin panel
# ---------------------------------------------------------------------------


def test_tab_analytics_origin_panel(tab_analytics_jsx_body: str) -> None:
    """The Origin panel (top-N-by-source filings chart + benign-rate table).

    Asserts, scoped to the Origin panel's own function body:
    (a) A `StackedAreaChart` fed `daily_by_source`, with the long tail folded
        into an `'other'` bucket.
    (b) A benign-rate table over `origin.sources` referencing `benign_rate`
        and `stamped_share` (stamped-vs-inferred split), whose segmented bar
        draws one segment per served resolution class —
        escalation_views.js::resolutionSegments over `s.classes` — rather than
        a fixed benign/actionable pair that hides every other class.
    (c) A `predictably_benign` badge.
    (d) A per-source `Sparkline` fed by `daily_spark`.
    (e) Rows sorted by benign COUNT — a `.sort(` referencing `.benign`.
    """
    body = tab_analytics_jsx_body

    assert 'function OriginPanel(' in body, (
        'tab_escalation_analytics.jsx does not define `function OriginPanel(` — '
        'add the Origin panel component.'
    )
    origin_body = extract_function_body(body, 'OriginPanel')

    # (a) StackedAreaChart over daily_by_source, long tail folded into 'other'.
    assert 'daily_by_source' in origin_body, (
        'OriginPanel does not reference `daily_by_source` — the filings-by-source '
        'chart must be built from origin.daily_by_source.'
    )
    assert '<C.StackedAreaChart' in origin_body, (
        'OriginPanel does not render <C.StackedAreaChart — the top-N-by-source '
        'filings/day chart must use the StackedAreaChart primitive from '
        'window.DF_CHARTS.'
    )
    assert "'other'" in origin_body, (
        "OriginPanel does not reference an `'other'` bucket — sources beyond the "
        'top-N must be folded into an "other" stack rather than dropped.'
    )

    # (b) Benign-rate table over sources[], stamped-vs-inferred split, actionable.
    assert 'sources' in origin_body, (
        'OriginPanel does not reference `sources` — the benign-rate table must be '
        'built from origin.sources.'
    )
    assert 'benign_rate' in origin_body, (
        'OriginPanel does not reference `benign_rate` in the per-source table.'
    )
    assert 'stamped_share' in origin_body, (
        'OriginPanel does not reference `stamped_share` — render the stamped-vs-'
        'inferred split.'
    )
    assert re.search(r'resolutionSegments\(\s*s\.classes\s*\)\.map\(', origin_body), (
        'OriginPanel does not draw its bar from `resolutionSegments(s.classes).map(` — '
        'every served resolution class gets a segment, so the parts add up to the '
        'whole the benign rate is a share of.'
    )
    origin_code = strip_js_comments(origin_body)
    assert not re.search(r'\bs\.(benign|actionable)\b', origin_code), (
        'OriginPanel still reads `s.benign`/`s.actionable` — the payload serves the '
        'split as `s.classes`, keyed by every resolution class.'
    )

    # (c) predictably_benign badge.
    assert 'predictably_benign' in origin_body, (
        'OriginPanel does not reference `predictably_benign` — render a badge when '
        'a source is predictably benign.'
    )

    # (d) Per-source Sparkline fed by daily_spark.
    assert '<C.Sparkline' in origin_body, (
        'OriginPanel does not render <C.Sparkline — add the per-source daily_spark '
        'column.'
    )
    assert 'daily_spark' in origin_body, (
        'OriginPanel does not reference `daily_spark` — feed it to the per-source '
        'Sparkline column.'
    )

    # (e) Rows sorted by benign COUNT: SOME .sort( call references .benign nearby
    # (the panel may also .sort() dates/rankings for the chart — scan every
    # occurrence rather than assuming the first one is the row sort).
    sort_positions = [m.start() for m in re.finditer(r'\.sort\(', origin_body)]
    assert sort_positions, (
        'OriginPanel does not call `.sort(` — the benign-rate table rows must be '
        'sorted DESC by benign count.'
    )
    assert any('.benign' in origin_body[i : i + 120] for i in sort_positions), (
        'No `.sort(` call in OriginPanel references `.benign` nearby — rows must be '
        'sorted by benign COUNT (volume × rate), not alphabetically or by filings.'
    )


# ---------------------------------------------------------------------------
# step-13 test: Lifespan panel
# ---------------------------------------------------------------------------


def test_tab_analytics_lifespan_panel(tab_analytics_jsx_body: str) -> None:
    """The Lifespan panel (percentile tiles + tier-overlaid ECDF + open items).

    Asserts, scoped to the Lifespan panel's own function body:
    (a) `StatTile` percentiles keyed by level, from `percentiles_by_level`.
    (b) A client-side ECDF built from `lifespan.samples`, fed to a
        `LineChart` with one series per resolver tier.
    (c) A log-x treatment (`Math.log`) with a vertical 6h (`21600`) freshness
        marker.
    (d) An open-items list sorted DESC by `age_secs`, with `breach_6h`
        highlighting.
    (e) A render-when-present `triage_segments` block, guarded by
        `lifespan.triage_segments &&`.
    """
    body = tab_analytics_jsx_body

    assert 'function LifespanPanel(' in body, (
        'tab_escalation_analytics.jsx does not define `function LifespanPanel(` — '
        'add the Lifespan panel component.'
    )
    lifespan_body = extract_function_body(body, 'LifespanPanel')

    # (a) StatTile percentiles keyed by level from percentiles_by_level.
    assert 'percentiles_by_level' in lifespan_body, (
        'LifespanPanel does not reference `percentiles_by_level` — the percentile '
        'StatTiles must be built from lifespan.percentiles_by_level.'
    )
    assert '<C.StatTile' in lifespan_body, (
        'LifespanPanel does not render <C.StatTile — add percentile tiles per level.'
    )

    # (b) ECDF from samples, overlaid by resolver tier, on a LineChart.
    assert 'samples' in lifespan_body, (
        'LifespanPanel does not reference `samples` — the ECDF must be built from '
        'lifespan.samples.'
    )
    assert '<C.LineChart' in lifespan_body, (
        'LifespanPanel does not render <C.LineChart — the ECDF must use the '
        'LineChart primitive.'
    )
    assert 'tier' in lifespan_body, (
        'LifespanPanel does not reference `tier` — the ECDF must be overlaid with '
        'one series per resolver tier.'
    )

    # (c) log-x treatment + vertical 6h freshness marker.
    assert 'Math.log' in lifespan_body, (
        'LifespanPanel does not reference `Math.log` — the ECDF threshold grid must '
        'be log-spaced (log-x axis).'
    )
    assert '21600' in lifespan_body, (
        'LifespanPanel does not reference `21600` (6h in seconds) — add a vertical '
        '6h freshness marker over the ECDF.'
    )

    # (d) Open-items list sorted DESC by age_secs, breach_6h highlighting.
    assert 'open_items' in lifespan_body, (
        'LifespanPanel does not reference `open_items` — add the open-items list.'
    )
    sort_positions = [m.start() for m in re.finditer(r'\.sort\(', lifespan_body)]
    assert sort_positions, (
        'LifespanPanel does not call `.sort(` — open_items must be sorted DESC by '
        'age_secs.'
    )
    assert any('age_secs' in lifespan_body[i : i + 120] for i in sort_positions), (
        'No `.sort(` call in LifespanPanel references `age_secs` nearby — open '
        'items must be ranked by pending age.'
    )
    assert 'breach_6h' in lifespan_body, (
        'LifespanPanel does not reference `breach_6h` — highlight open items that '
        'have breached the 6h freshness threshold.'
    )

    # (e) render-when-present triage_segments block (2555 forward-compat).
    assert re.search(r'lifespan\.triage_segments\s*&&', lifespan_body), (
        'LifespanPanel does not guard a block with `lifespan.triage_segments &&` — '
        'the filed→triaged→resolved segment block must render only when present, '
        'not be zero-filled.'
    )


# ---------------------------------------------------------------------------
# step-15 test: Workflow panel
# ---------------------------------------------------------------------------


def test_tab_analytics_workflow_panel(tab_analytics_jsx_body: str) -> None:
    """The Workflow panel (tier-absorption chart + action mix + churn/throughput
    + a reserved ζ flow-diagram mount seam).

    Asserts, scoped to the Workflow panel's own function body:
    (a) A 100%-normalized `StackedAreaChart` of tier absorption from
        `tier_weekly`, with a per-week normalization (division by a week
        total).
    (b) A total-volume `Sparkline` above the tier-absorption chart.
    (c) An action-mix `Donut` from `action_mix`.
    (d) A churn `LineChart` from `churn_daily`.
    (e) An esc-per-done `LineChart` from `esc_per_done_daily`, plotting
        `ratio`.
    (f) A reserved `esc-flow-slot` mount seam fed the windowed `flow_daily`.
    """
    body = tab_analytics_jsx_body

    assert 'function WorkflowPanel(' in body, (
        'tab_escalation_analytics.jsx does not define `function WorkflowPanel(` — '
        'add the Workflow panel component.'
    )
    workflow_body = extract_function_body(body, 'WorkflowPanel')

    # (a) 100%-normalized StackedAreaChart of tier absorption from tier_weekly.
    assert 'tier_weekly' in workflow_body, (
        'WorkflowPanel does not reference `tier_weekly` — the tier-absorption '
        'chart must be built from workflow.tier_weekly.'
    )
    assert '<C.StackedAreaChart' in workflow_body, (
        'WorkflowPanel does not render <C.StackedAreaChart — the 100%-normalized '
        'tier-absorption chart must use the StackedAreaChart primitive.'
    )
    assert re.search(r'/\s*\w*[Tt]otal', workflow_body), (
        'WorkflowPanel does not divide by a week-total-like variable — the '
        'tier-absorption chart must be 100%-normalized (each tier count ÷ week '
        'total), not raw counts.'
    )

    # (b) total-volume Sparkline above the tier-absorption chart.
    assert '<C.Sparkline' in workflow_body, (
        'WorkflowPanel does not render <C.Sparkline — add a total-volume '
        'sparkline above the tier-absorption chart.'
    )

    # (c) action-mix Donut.
    assert 'action_mix' in workflow_body, (
        'WorkflowPanel does not reference `action_mix` — add the action-mix donut.'
    )
    assert '<C.Donut' in workflow_body, (
        'WorkflowPanel does not render <C.Donut — the action-mix chart must use '
        'the Donut primitive.'
    )
    # The donut states the population it divides: the project's `terminal`
    # count, the one whole that origin's classes and action_mix both sum to.
    assert re.search(r'of \{terminal\} terminal', workflow_body), (
        'WorkflowPanel does not caption the action-mix donut `of {terminal} terminal` '
        '— the donut must say which population its shares are of.'
    )
    tab_body = extract_function_body(body, 'EscalationAnalyticsTab')
    assert re.search(r'<WorkflowPanel\b[^>]*\bterminal=\{p\.terminal\}', tab_body), (
        'EscalationAnalyticsTab does not pass `terminal={p.terminal}` to WorkflowPanel.'
    )

    # (d)/(e) churn + esc-per-done LineCharts (two distinct charts).
    assert 'churn_daily' in workflow_body, (
        'WorkflowPanel does not reference `churn_daily` — add the churn LineChart.'
    )
    assert 'esc_per_done_daily' in workflow_body, (
        'WorkflowPanel does not reference `esc_per_done_daily` — add the '
        'esc-per-done LineChart.'
    )
    line_chart_positions = [m.start() for m in re.finditer(r'<C\.LineChart', workflow_body)]
    assert len(line_chart_positions) >= 2, (
        'WorkflowPanel must render at least two <C.LineChart charts — one for '
        'churn_daily, one for esc_per_done_daily.'
    )
    assert any(
        'ratio' in workflow_body[i : i + 300] for i in line_chart_positions
    ), (
        'No <C.LineChart in WorkflowPanel is fed a `ratio`-derived series nearby — '
        'the esc-per-done chart must plot esc_per_done_daily[].ratio.'
    )

    # (f) reserved esc-flow-slot mount seam, fed the windowed flow_daily.
    assert 'esc-flow-slot' in workflow_body, (
        'WorkflowPanel does not render an `esc-flow-slot` placeholder — reserve a '
        'stable mount seam for the ζ lifecycle-flow-diagram component (dep on δ).'
    )
    assert 'flow_daily' in workflow_body, (
        'WorkflowPanel does not reference `flow_daily` — the esc-flow-slot must be '
        'fed the windowed flow_daily data.'
    )


def test_esc_per_done_chart_does_not_compact_its_series(tab_analytics_jsx_body: str) -> None:
    """A null-ratio day keeps its x-axis slot instead of being dropped (task 3489).

    ``esc_per_done_daily[].ratio`` is null on days where done == 0 — the ONLY
    consumer in the dashboard that originates a real hole.  This panel used to
    drop those rows entirely::

        const epdRows = escPerDoneDaily.filter(row => row.ratio != null);
        const epdDates = epdRows.map(row => row.date);

    which is worse than it looks: the filter removes the day from the LABEL row
    as well as from the values, so the series is COMPACTED and every surviving
    sample is silently redated — a Tuesday reading slides into Monday's slot.
    That is the precise hazard spark_path.js's header names, and it was only
    ever a workaround for LineChart having no gap support.  LineChart now
    breaks its line across a hole (task 3489), so the workaround is obsolete
    AND actively wrong.

    Asserted structurally rather than by comment wording: the dates and the
    values must come from the SAME row list, and that list must be the windowed
    rows themselves, not a filtered copy.
    """
    workflow_body = extract_function_body(tab_analytics_jsx_body, 'WorkflowPanel')

    filter_on_ratio = re.search(r'\.filter\([^)]*\bratio\b[^)]*\bnull\b', workflow_body)
    assert filter_on_ratio is None, (
        'WorkflowPanel still filters rows on a null `ratio`: '
        f'`{filter_on_ratio.group(0) if filter_on_ratio else ""}`. Dropping the '
        'row removes its date from the label row too, compacting the x-axis and '
        'redating every surviving sample. Pass the null through instead — '
        'LineChart draws it as a gap.'
    )

    date_sources = set(
        re.findall(r'(\w+)\s*\.map\(\s*\(?\s*\w+\s*\)?\s*=>\s*\w+\.date\b', workflow_body)
    )
    ratio_sources = set(
        re.findall(r'(\w+)\s*\.map\(\s*\(?\s*\w+\s*\)?\s*=>\s*\w+\.ratio\b', workflow_body)
    )
    assert date_sources, (
        'WorkflowPanel derives no `.date` label row via a `.map(row => row.date)` '
        '— the esc-per-done chart needs one label per row.'
    )
    assert ratio_sources, (
        'WorkflowPanel derives no `.ratio` series via a `.map(row => row.ratio)` '
        '— the esc-per-done chart must plot the ratios.'
    )
    assert date_sources == ratio_sources, (
        f'the esc-per-done labels come from {sorted(date_sources)} but the values '
        f'from {sorted(ratio_sources)}. Both must be derived from the SAME row '
        f'list, or a dropped/added row shifts the labels out of step with the '
        f'samples and silently redates the series.'
    )

    source = next(iter(ratio_sources))
    assignment = re.search(rf'\b(?:const|let|var)\s+{re.escape(source)}\s*=\s*([^;]+);', workflow_body)
    assert assignment is not None, (
        f'could not find where `{source}` (the row list feeding the esc-per-done '
        f'chart) is assigned in WorkflowPanel.'
    )
    assert '.filter(' not in assignment.group(1), (
        f'`{source}` is assigned from a filtered list: `{assignment.group(1).strip()}`. '
        f'The esc-per-done chart must be fed the windowed rows themselves, so a '
        f'day with no measurement keeps its slot and renders as a gap.'
    )


# ---------------------------------------------------------------------------
# task 5596 (PRD leaf eta): the analytics tab reads the corpus through
# escalation_views.js and states the age of the walk it shows
# ---------------------------------------------------------------------------


def test_tab_analytics_reads_escalation_views_at_module_scope(tab_analytics_jsx_body: str) -> None:
    """DF_ESCALATION_VIEWS is destructured at module scope, with no fallback."""
    code = strip_js_comments(tab_analytics_jsx_body)
    m = re.search(r'const\s*\{([^}]*)\}\s*=\s*window\.DF_ESCALATION_VIEWS\s*;', code)
    assert m is not None, (
        'tab_escalation_analytics.jsx does not destructure `window.DF_ESCALATION_VIEWS` '
        'at module scope (`const { … } = window.DF_ESCALATION_VIEWS;`, no `|| {}`).'
    )
    names = {n.split(':')[-1].strip() for n in m.group(1).split(',') if n.strip()}
    for name in ('resolutionSegments', 'corpusAgeCaption', 'openInHistoryOver'):
        assert name in names, (
            f'tab_escalation_analytics.jsx does not take `{name}` from DF_ESCALATION_VIEWS.'
        )


def test_tab_analytics_states_the_corpus_age(tab_analytics_jsx_body: str) -> None:
    """The tab renders how old the corpus walk behind every panel is."""
    tab_body = extract_function_body(strip_js_comments(tab_analytics_jsx_body), 'EscalationAnalyticsTab')
    assert re.search(r'\{\s*corpusAgeCaption\(', tab_body), (
        'EscalationAnalyticsTab renders no `{corpusAgeCaption(…)}` — the payload is '
        'derived from a cached walk and must say when that walk was.'
    )
