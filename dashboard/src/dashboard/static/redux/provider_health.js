// provider_health.js — the Overview's Provider health strip's reading of
// COSTS.provider_health, the api_error row stream that
// dashboard/src/dashboard/data/provider_health.py::read_api_error_series
// buckets. shared/src/shared/api_health.py::ApiHealthGate writes those rows
// only on a provider 5xx, so no rows reads as no 5xx recorded and never as
// healthy, and an unread source (null) reads as no data.
//
// A PLAIN-JS CLASSIC SCRIPT, NOT A .jsx MODULE, so its decisions are
// EXECUTABLE: dashboard/tests/js/provider_health.test.mjs runs them.
// pins_recovery.js's header holds the CANONICAL statement of why.
//
// It reads no window global; index.html loads it before tab_overview.jsx.

function providerHealthPercent(rate) {
  return `${+(rate * 100).toFixed(1)}%`;
}

function providerHealthPeak(rates) {
  const recorded = rates.filter(rate => rate != null);
  return recorded.length === 0 ? null : Math.max(...recorded);
}

// styles.css colours .dot and .badge only as ok, warn and bad, so the reading
// with no data borrows the neutral idle status dot and the muted badge.
function providerHealthClasses(tone) {
  return tone === 'unknown'
    ? { dotClass: 'status-dot idle', badgeClass: 'badge muted' }
    : { dotClass: `dot ${tone}`, badgeClass: `badge ${tone}` };
}

function providerHealthRead(tone, text, sparkline) {
  return { tone, text, sparkline, ...providerHealthClasses(tone) };
}

// The degraded flag is history: a row is written only on a 5xx, so the newest
// bucket says the gate was degraded at a 5xx inside it, not that it still is.
function providerHealthReading(series) {
  if (series == null) {
    return providerHealthRead('unknown', 'no provider-health data', []);
  }
  const span = `${series.hours}h`;
  const sparkline = series.peak_rate.map(rate => (rate == null ? 0 : rate * 100));
  const total = series.failures.reduce((n, count) => n + count, 0);
  if (total === 0) {
    return providerHealthRead('ok', `no 5xx recorded · ${span}`, sparkline);
  }
  const peak = providerHealthPeak(series.peak_rate);
  const counted = [`${total} 5xx · ${span}`, ...(peak == null ? [] : [`peak ${providerHealthPercent(peak)}`])];
  if (series.degraded.at(-1)) {
    const recent = `gate degraded in the last ${series.bucket_secs / 60} min`;
    return providerHealthRead('bad', [recent, ...counted].join(' · '), sparkline);
  }
  return providerHealthRead('warn', counted.join(' · '), sparkline);
}

// Module-unique export const, never a bare `API` — the CANONICAL note in
// datum.js's header, enforced at runtime by classic_script_scope.test.mjs.
const PROVIDER_HEALTH_API = {
  providerHealthReading,
};

if (typeof module !== 'undefined' && module.exports) {
  module.exports = PROVIDER_HEALTH_API;
}
if (typeof window !== 'undefined') {
  window.DF_PROVIDER_HEALTH = PROVIDER_HEALTH_API;
}
