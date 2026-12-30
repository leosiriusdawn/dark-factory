# Unified Dashboard Rate Graph (`RateCard`)

**Status:** active (B+H). Authored 2026-12-18 via `/team /prd` with Leo's design rulings (2026-12-18) and finalized against blind adversarial review (`R01`–`R20`).
**Type:** cross-cutting dashboard unification replacing seven ad-hoc rate implementations (10 full rate plots + 2 `BurnTab` velocity sparks) and providing the shared contract consumed by `plans/dashboard-tasks-pin-queue-overhaul-prd.md`.
**Code anchors** verified against main `a9a30f76d2` (`2026-12-18`). Main moves fast — cite-by-symbol; re-locate lines at implementation time.

---

## 1. Goal

Replace the dashboard's scattered, inconsistent rate-over-time charts with **one shared pure backend rate-series builder** (`dashboard/src/dashboard/data/rate_series.py`), **one wire validation adapter**, and **one shared frontend card component** (`dashboard/src/dashboard/static/redux/rate_card.jsx` + `rate_axis.js` + `rate_bars.js`), reused uniformly everywhere the dashboard displays a rate over time.

When this PRD lands, an operator observes:

- **Smooth default + synchronized discrete-bins toggle on every rate card:** Every adopted card renders a smooth trailing-rate curve by default and exposes a `Smooth | Bins` toggle (global synchronized preference `df.rate.mode`, or dedicated `modeKey` when a card defaults to `bins` such as Orchestrators `Closed / day`) switching immediately to discrete round-period bins and back with zero extra network request.
- **Readable UTC-aligned X-axis (5–13 round ticks):** Every rate card draws its grid and X-axis ticks on exact UTC clock boundaries while keeping headline denominators exact to the true requested or observed time span. Unaligned ticks such as `12:28, 15:43, 18:58` disappear.
- **Prominent large-number / small-caption headline + structured alert pills:** Each card displays a large primary `now` rate (`headline.now`), a small unit and trailing-span caption, a secondary `mean` over the effective span, and optional component alert pills (e.g. red `main_health_fix` warning badge when `> 0`) driven by declarative rules — never buried in tiny `.panel-head .meta` text.
- **Stacked areas, lines, opt-in overlays, signed rates, and derived ratios on one scale:** One SVG draws non-negative stacked areas (smooth) / stacked bars (discrete), overlaid lines, opt-in overlay series already on the wire (e.g. PRD 2's `+watchdog`), signed rates (Burndown backlog delta), and derived trailing-sum ratios (`Escalations per task done`) on one exact UTC time axis.
- **Honest `window=all`, producer coverage, partial bins, holes, and regime marks:**
  - `window=all` spans `[store_epoch, now]` (earliest timestamp in the backing store, capped at `3650d`), fixing Merge Queue's ~24× understated `all` mean (`87,600h` denominator) and eliminating Costs' 3,650 pre-filled zero days.
  - Per-series / per-source `coverage_start` and `coverage_through` work on **all windows** (`24h`..`all`), emitting honest `null` holes (`no_producer`, `trailing_warmup`, `retention_horizon`, `collector_gap`, `source_lag`, `zero_denominator`, `source_unavailable`) rather than fabricated zeros.
  - When smooth mode has `< 2` plottable points (e.g. a 3-day store on `window=all` during its 7d trailing warm-up), the card renders observed `mean` / `total` plus a clear insufficient-history state with a one-click local `Switch to Bins` action (without overwriting saved `df.rate.mode`).
  - Partial discrete bins normalize when exposure is meaningful (`covered_fraction >= 0.10`), draw hatched, and isolate tiny `< 10%` edge stubs (`insufficient_exposure: true`, `value: null`) from autoscaling so a 1-second slice never causes a 3,600× Y-axis spike.
  - Regime marks place by UTC instant (`chart_marks.js::instantMarks`) and report omitted out-of-window counts explicitly.

### Complete Adopted Surface & Chart-Site Inventory (7 Surfaces · 12 Sites + PRD 2 Seam)

| # | Tab & component | Chart / element | Endpoint & wire key | `source_kind` | `unit` | `primary_keys` & series behavior |
|---|---|---|---|---|---|---|
| 1 | `tabs.jsx::MergeTab` | `Throughput` card | `/api/v2/dashboard/merge-queue` `MERGE_QUEUE[p].landing_rate` | `weighted_instants` | `landings/day` | `['landings']` line |
| 2 | `tabs.jsx::BurnTab` | Per-project `Completion rate` card | `/api/v2/dashboard/burndown` `BURNDOWN_BY_PROJECT[p].completion_rate` | `cumulative_samples` | `tasks/day` | `['done']` net clamped (`signed=False`) |
| 3 | `tabs.jsx::BurnTab` | Per-project `Backlog change` card | `/api/v2/dashboard/burndown` `BURNDOWN_BY_PROJECT[p].backlog_delta_rate` | `cumulative_samples` | `tasks/day` | `['pending_delta']` net signed (`signed=True`) |
| 4 | `tabs.jsx::BurnTab` | Aggregate `Net velocity` `StatTile` spark + `Per project · summary` table `Trend` spark + `BURNDOWN.completion_rate` | `/api/v2/dashboard/burndown` `BURNDOWN.completion_rate`, `BURNDOWN_BY_PROJECT[p].completion_rate` | `cumulative_samples` | `tasks/day` | Bound directly to `smooth` values (`null`-gap aware, no toggle, retiring `deriveVelocitySeries`; client `SMOOTHING_OPTIONS` chip removed) |
| 5 | `tabs.jsx::OrchTab` | `Closed / day` card | `/api/v2/dashboard/burndown` `BURNDOWN_BY_PROJECT[p].completion_rate` | `cumulative_samples` | `tasks/day` | Honors served Burndown `WINDOW` echo & ladder; `defaultMode="bins"`, `modeKey="df.rate.mode.orch"`, captions actual bin width |
| 6 | `tab_overview.jsx::OverviewTab` | `Activity timeline` card | `/api/v2/dashboard/memory-graphs` `MEMORY_OPS.rate` | `hourly_counts` | `ops/hour` | `['reads', 'writes']` + `other` stacked bars / areas (fixed 24h) |
| 7 | `tabs.jsx::MemoryTab` | `Reads vs writes` card | `/api/v2/dashboard/memory-graphs` `MEMORY_OPS.rate` | `hourly_counts` | `ops/hour` | Same `MEMORY_OPS.rate` series (preserves `by_operation` breakdown & `StatTile` queue/WAL histories) |
| 8 | `tabs.jsx::CostsTab` | `Spend trend` card | `/api/v2/dashboard/costs` `COSTS.spend_rate` | `weighted_instants` | `usd/day` | `['cost']` weighted by `invocations.cost_usd` (preserves raw `$` `summary.total`, `today`, `delta_pct`, `p95`, donuts/bars) |
| 9 | `tab_escalation_analytics.jsx::WorkflowPanel` | `Churn — same-task re-filings within 24h` card | `/api/v2/dashboard/escalation-analytics` `by_window[win].churn_rate` | `weighted_instants` | `filings/day` | `['churn']` line + `instantMarks` (dense UTC grid across zero-churn dates) |
| 10 | `tab_escalation_analytics.jsx::WorkflowPanel` | `Escalations per task done` card | `/api/v2/dashboard/escalation-analytics` `by_window[win].esc_per_done_rate` | `weighted_instants` + `RatioSpec` | `ratio` | Ratio of trailing/bin sums (`filings / done`), non-rounding Y format |
| 11 | `tab_escalation_analytics.jsx::OriginPanel` | `Origin — filings by source` card | `/api/v2/dashboard/escalation-analytics` `by_window[win].origin_rate` | `weighted_instants` | `filings/day` | Top-6 sources + `other` deterministic window ranking across smooth/bins modes + `instantMarks`; per-source table `daily_spark` reads dense UTC daily counts |
| S8 | PRD 2 `pin_flow_cards.jsx` (consumer) | `Pinned Throughput` card | `/api/v2/dashboard/pin-queue` `PIN_THROUGHPUT` | `weighted_instants` | `tasks/day` | Consumes §5 Contract (`operator` + `main_health_fix` stack, `starvation_watchdog` opt-in, `main_health_fix > 0` alert pill) |

*(Total: **7 existing dashboard rate surfaces spanning 10 full `RateCard` mounts + 2 bound `BurnTab` velocity sparks**, plus PRD 2's `Pinned Throughput` consumer.)*

---

## 2. Background & Live Defects Verified at `a9a30f76d2`

Inspection of all dashboard tabs confirmed these structural defects on `main`:

- **Unaligned X-axes & index spacing:** `charts.jsx::LineChart` thins labels by column index (`i % ceil(n/8)`) and `StackedAreaChart` by `i % ceil(n/6)`. `spark_path.js::axisPaths` places every point at `i / (n - 1)` instead of exact UTC instant. `merge_queue.py::trailing_landing_rates` anchors grid points on wall-clock `now` (`12:28, 15:43, 18:58`), while sibling `queue_depth_timeseries` aligns via `_align_bucket`.
- **Headline `now == mean` bug (`T-14518`):** `merge_queue.py::TRAILING_WINDOW_LADDER` mapped every `hours <= 14*24` to `1440m` (24h), making `values[-1]` equal `window_mean_per_day` at `24h`. `T-14518` (`in-progress`) adds `(24, 360)` (6h); PRD 1 replaces the ad-hoc ladder cleanly with the shared ladder in `rate_window.py`.
- **Dishonest `window=all`, retention & sparse series:** `api/window.py::_WINDOW_DAYS['all'] = 3650` causes `merge_queue.py` to divide by `87,600h` and `redux_api.py::_shape_landing_rate` to trim leading zeros from the plot edge; `costs.py::get_cost_trend` pre-fills 3,650 zero days and breaks `24h` (`days=1`) into a single point; `escalation_analytics.py` serves unwindowed sparse date dicts (causing `chart_marks.js::dateLabelMarks` to silently drop regime markers on zero-churn dates, and precluding a true 7d `1d`-trailing curve from a cached `all` payload); `burndown.py::apply_retention` (`retention.py`) downsamples to hourly past `RAW_RETENTION` (`7d`) and expires past `MAX_RETENTION` (`90d`), which a uniform `600s` cadence check would misread as 1/6 coverage gaps.
- **Fabricated zeros & partial-bucket spikes/dips:** `charts.jsx::deriveVelocitySeries` forces sample `0` and NaN labels to `0`; `burndown.py::compute_window_completion` divides by distinct UTC calendar days (halving a 24h velocity across midnight); `write_journal.py::get_memory_ops` labels hours as bare `HH:MM` and renders partial newest hours as full bars (while lacking sub-hour timestamps, so exact mid-hour trailing windows are impossible without stating an hourly resolution contract).
- **Stacked chart & negative-baseline mismatch:** `spark_path.js::stackedAreaPaths` hardcodes `min = 0` and closes fills to bottom; `BarChart` is single-series with no hole/partial/stack geometry.

---

## 3. Resolved Design Decisions (Leo, 2026-12-18)

1. **D1 — Both smooth trailing curve (default) and discrete round-period bins:** `RateCard` defaults to smooth trailing rate (`smooth`) and toggles immediately (`Smooth | Bins`) to round-period discrete bins without extra network requests.
2. **D2 — Retire Burndown's separate smoothing-window chip (task 1742):** `BurnTab` adopts `RateCard`'s unified ladder (`24h→6h, 7d→1d, 30d/90d→7d`) + `Smooth | Bins`, and removes client `deriveVelocitySeries` smoothing. `OrchTab`'s `Closed / day` honors the served Burndown `WINDOW` echo/ladder, defaulting to `bins` (`defaultMode="bins"`, `modeKey="df.rate.mode.orch"`) and captioning the served bin width (`1h`, `6h`, `1d`).
3. **D3 — Include `Escalations per task done` (`ratio`), weighted-instant `Costs` (`$/day`), and `Origin` stacked area:**
   - `Escalations per task done` computes ratio-of-sums (`Σnum / Σden`), never averaging per-bucket ratios, emits `null` (`zero_denominator`) when `Σden == 0`, sets ONLY the ratio card to `DatumState.UNKNOWN` if `runs.db` is unreadable (distinct from `Σden == 0`), and never integer-rounds `unit === 'ratio'`.
   - `Costs` aggregates weighted `invocations.completed_at` instants across ALL attempts (S20 C7 `cost_usd`), displayed in `$/day` across all windows while keeping raw `$` spend/delta/donut metrics unchanged in `COSTS.summary` / `COSTS.by_*`.
   - Escalation Analytics `/api/v2/dashboard/escalation-analytics` serves pre-windowed projections `by_window: {"7d", "28d", "all"}` memoized per corpus generation (eliminating local re-slicing of wrong trailing widths without changing polled URLs in `data.js`).
4. **D4 — Mode persistence, synchronization & insufficient-history handling:** Global `df.rate.mode` (default `'smooth'`, managed through `persisted_state.js::useSharedPersistedState`) synchronizes simultaneously mounted `RateCard`s via one shared subscription (respecting `persisted_state.js`'s key-present-only-when-non-default rule); cards with distinct defaults (e.g. `OrchTab` `'bins'`) use an explicit `modeKey`. On `window=all`, `[store_epoch, store_epoch + trailing)` emits honest `null` holes (`trailing_warmup`). When fewer than 2 plottable smooth points exist, `RateCard` shows observed `mean` / `total`, explains the warm-up/retention limit, and offers a one-click local `Switch to Bins` action (without altering `df.rate.mode`).
5. **D5 — Memory / Overview `Activity timeline` stays 24h-only & explicit hourly resolution:** `write_journal.py::get_memory_ops` (and S22 `ε` S15 C4 hourly counters) provides integer hourly buckets with no sub-hour timestamps. It reads `31` hourly keys covering display `24h` + `6h` trailing support, anchors `headline.now` on `last_complete_hour = align_floor(now, 1h)` (`now_basis: "last_complete_hour"`, explicitly captioned `through HH:00 UTC`), computes `headline.mean` and `totals` over `[span.start, now]`, and stays capped at fixed `24h` until a multi-day rollup exists.
6. **D6 — Exact `span` vs UTC-aligned grid + partial-bin exposure floor:** Denominators (`headline.mean`, `headline.now` outside `hourly_counts`) always measure exact `[span.start, now]` / `(now - trailing, now]` — never rounded to the UTC grid. To prevent 1-second partial edges from exploding shared Y-scales by `3,600×`, `MIN_PARTIAL_COVERAGE_FRACTION = 0.10` (`10%`): bins below `0.10` emit `value = None` + `insufficient_exposure = True` + raw `counts`/`covered_seconds`/`covered_fraction`/`projected_value`, drawn as hatched low-exposure edge indicators outside autoscaling.
7. **D7 — `LineChart` and `StackedAreaChart` remain untouched; RateCard uses pure exact-instant geometry:** `RateCard` does NOT reuse index-spaced `spark_path.js::axisPaths` or non-negative `stackedAreaPaths`. Instead, exact UTC instant fraction mapping (`xFraction = (t - span.start) / (span.end - span.start)`), `null`-hole segment splitting, zero-baseline signed lines, non-negative stacks, and `rate_bars.js::stackedBarRects` live cleanly in `rate_axis.js` + `rate_bars.js` while sharing `charts.jsx::PLOT_PAD` and `charts.jsx::Markers`.
8. **D8 — Sequencing against pending S22 & `T-14518`, plus frontend behavior-test discipline:** `α` waits on `T-14518`; adoption leaves sequence after owning S22 tasks (`θ` `T-9852`, `ι` `T-9853`, `γ1` `T-9791`, `ε` `T-9818`, `λ` `T-9864`, `ν` `T-9868`, `ξ2` `T-9874`, `π2`–`π6` `T-9881/9884/9885/9886/9887`, `π8` `T-9889`, `ο` `T-9892`) and serialize via explicit DAG edges on `payload_budgets.json`, `_payload_fleet.py`, `redux_api.py`, `tabs.jsx`, and `burndown.py`. Python unit/contract tests live in pytest; **all frontend tests** live in pure `.test.mjs` (`node --test` / `dom_harness.mjs`) — zero new Python source-text assertions (`S22 ο`).

---

## 4. Sketch of Approach & Module Architecture

Architecture cites `docs/code-quality.md` heuristics by name:

- **Heuristic 3 (*carefully factored orthogonal dimensions of variability*):**
  1. **Store reading (`data/*` + `shared/runs_read/*` + `shared/cost_store.py`):** Bounded queries offloaded via `asyncio.to_thread`; `rate_series.py` performs zero I/O or wall-clock reads (`now` is injected).
  2. **Window → step/grid/trailing/bin/tick resolution (`RATE_WINDOW_SPEC`):** Typed `FixedStep` / `CalendarStep` descriptors in `rate_window.py`, which `rate_series.py` imports.
  3. **Envelope & provenance (`rate_series_datum` adapter):** Wraps valid `RateSeries` or constructs `DatumState.UNKNOWN` / `LOWER_BOUND` independently of series arithmetic (`build_rate_series` always returns `RateSeries`, never half-empty `Datum`).
  4. **Frontend geometry & rendering (`rate_axis.js`, `rate_bars.js`, `rate_card.jsx`):** Client controls layout, colors (`--fg-0`..`--fg-3`, `PALETTE`), stacking, opt-in chips, and alerts; backend never carries styling.
- **Heuristic 6 (*well-defined purpose*) & Heuristic 14 (*no file too large*) & Heuristic 13 (*files make internal sense in isolation*):** `charts.jsx` (786 L), `spark_path.js` (668 L), and `tabs.jsx` (1,354 L) avoid new monolith bloat:
  - `dashboard/src/dashboard/data/rate_window.py` (UTC time grid, steps and alignment, `RATE_WINDOW_SPEC` ladder; the one home of these names, which `rate_series.py` imports and does not re-export).
  - `dashboard/src/dashboard/data/rate_series.py` (pure builder, validator, `RateMark`, `rate_series_datum` adapter).
  - `dashboard/src/dashboard/static/redux/rate_axis.js` (`window.DF_RATE_AXIS`, `RATE_AXIS_API` — `parseUtcMs`, `tickFractions`, `niceRateYGeom`, `formatRateValue`, `formatSpanCaption`, `headlineReading`, `projectRateMode`, `smoothSeriesPaths`, `evalRateAlerts`, `rateSeriesReader`).
  - `dashboard/src/dashboard/static/redux/rate_bars.js` (`window.DF_RATE_BARS`, `RATE_BARS_API` — `stackedBarRects`).
  - `dashboard/src/dashboard/static/redux/chart_marks.js` (additive `instantMarks(span, marks)` returning `{visible, omittedOutOfWindow}`).
  - `dashboard/src/dashboard/static/redux/persisted_state.js` (additive `useSharedPersistedState` subscription sync).
  - `dashboard/src/dashboard/static/redux/rate_card.jsx` (`window.DF_RATE_CARD = { RateCard }`).
- **Heuristic 11 (*SPOT*) & INV-5 (*no-lockstep-duplication*):** Retire `BUCKET_LADDER`, `TRAILING_WINDOW_LADDER`, and `_align_bucket` from `merge_queue.py` (importing shared alignment from `rate_window.py`); keep `queue_depth_timeseries` bin spacing preserved explicitly. One tick generator on backend; one formatter & geometry helper on client.
- **Heuristic 10 (*clear invariants, informatively, redundantly, uniformly enforced*) & Heuristic 12 (*structured data instead of meaningful strings*):** Typed enums for hole reasons, `span.kind`, `now_basis`, alert specs, and strict schema validation at both producer (`validate_rate_series`) and client (`rateSeriesReader` / `validateDatum`).

---

## 5. Contract (B+H)

### C1 — Backend Rate-Series Builder & Validation Adapter (`dashboard/src/dashboard/data/rate_series.py`)

The grid and ladder names in this section (the origin and limit constants, `FixedStep`, `CalendarStep`, `TimeStep`, `RateSpan`, the `RATE_WINDOW_SPEC` ladder below, and `align_floor` / `align_ceil`) live in `dashboard/src/dashboard/data/rate_window.py`, whose `__all__` is the authoritative list; everything else in C1 lives in `rate_series.py`.

#### Public types (frozen dataclasses, pure)

```python
SourceKind = Literal["weighted_instants", "hourly_counts", "cumulative_samples"]
HoleReason = Literal[
    "trailing_warmup",     # t_i < effective_start + trailing on observed window
    "no_producer",         # before coverage_start (e.g. PRD 2 pin journal cutover)
    "retention_horizon",   # smooth support truncated by burndown MAX_RETENTION (90d)
    "collector_gap",       # cumulative snapshot gap or reset
    "zero_denominator",    # derived RatioSpec denominator sum == 0
    "source_lag",          # after per-key coverage_through (e.g. stopped sync)
    "source_unavailable",  # underlying source could not be read
]

MONDAY_1970_EPOCH = datetime(1970, 1, 5, 0, 0, 0, tzinfo=UTC)
DEFAULT_FIXED_ORIGIN = datetime(1970, 1, 1, 0, 0, 0, tzinfo=UTC)
MAX_ALL_DAYS = 3650
MIN_PARTIAL_COVERAGE_FRACTION = 0.10

@dataclass(frozen=True)
class FixedStep:
    kind: Literal["fixed"] = "fixed"
    minutes: int = 60
    origin: datetime = DEFAULT_FIXED_ORIGIN  # use MONDAY_1970_EPOCH for 7d weekly ticks

@dataclass(frozen=True)
class CalendarStep:
    kind: Literal["calendar"] = "calendar"
    unit: Literal["month", "quarter", "year"]
    count: int = 1  # aligned to UTC 1st of month / Jan-Apr-Jul-Oct / Jan-01 00:00Z

TimeStep = FixedStep | CalendarStep

@dataclass(frozen=True)
class RateSpan:
    start: datetime          # exact span start (NOT aligned to tick/step)
    end: datetime            # exact injected now
    kind: Literal["window", "observed", "truncated"]
    requested_hours: float | None
    truncated: bool
    truncated_at: datetime | None  # non-null when clamped to MAX_ALL_DAYS

@dataclass(frozen=True)
class WeightedInstant:
    at: datetime             # aware UTC
    weight: float = 1.0      # finite float (non-finite rejected/counted in diagnostics)

@dataclass(frozen=True)
class HourlyCount:
    hour_start: datetime     # aware UTC, aligned to :00:00
    count: float | None      # None = missing/unreadable; 0.0 = confirmed zero ops
    covered_seconds: float   # in [0.0, 3600.0]

@dataclass(frozen=True)
class CumulativeSample:
    at: datetime             # aware UTC
    value: float             # finite cumulative counter

@dataclass(frozen=True)
class RatioSpec:
    key: str
    numerator_key: str
    denominator_key: str

@dataclass(frozen=True)
class RateMark:
    key: str
    kind: str                # chart_marks.js style kind (e.g. "regime", "deploy")
    label: str
    at: datetime             # aware UTC (date-only inputs convert to 00:00:00Z)

DEFAULT_BURNDOWN_CADENCE: tuple[tuple[timedelta | None, float], ...] = (
    (timedelta(days=7), 600.0),   # RAW_RETENTION
    (None, 3600.0),               # downsampled hourly up to MAX_RETENTION (90d)
)

def build_rate_series(
    *,
    sources: Mapping[str, Sequence[WeightedInstant] | Sequence[HourlyCount] | Sequence[CumulativeSample]],
    source_kind: SourceKind,
    window_key: str,                           # "24h" | "7d" | "28d" | "30d" | "90d" | "all"
    now: datetime,                             # aware UTC, injected
    unit: str,                                 # e.g. "landings/day", "tasks/day", "usd/day", "ops/hour", "filings/day", "ratio"
    rate_scale_seconds: float = 86400.0,
    primary_keys: Sequence[str] | None = None, # defaults to all source keys (+ ratio keys if sole outputs)
    store_epoch: datetime | None = None,       # required on "all" unless all keys empty -> adapter returns UNKNOWN
    coverage_start: datetime | Mapping[str, datetime | None] | None = None,   # honored on ALL windows
    coverage_through: datetime | Mapping[str, datetime | None] | None = None, # honored on ALL windows
    unavailable_keys: AbstractSet[str] = frozenset(),
    signed: bool = False,
    cumulative_mode: Literal["net_clamped", "net_signed"] = "net_clamped",
    ratios: Sequence[RatioSpec] = (),
    marks: Sequence[RateMark] = (),
    sample_cadence: Sequence[tuple[timedelta | None, float]] = DEFAULT_BURNDOWN_CADENCE,
    min_coverage_fraction: float = 0.5,        # trailing cumulative sample coverage threshold
    min_partial_exposure: float = MIN_PARTIAL_COVERAGE_FRACTION,
) -> RateSeries: ...

def rate_series_datum(
    *,
    series: RateSeries | None,
    as_of: datetime | None,
    reason: str | None = None,
    state_override: DatumState | None = None,  # e.g. UNKNOWN / LOWER_BOUND for unreadable peer DBs
    bound_notes: Sequence[str] = (),
) -> Datum[dict[str, Any]]: ...

def validate_rate_series(payload: Mapping[str, Any]) -> None: ...
```

#### Unified UTC-aligned ladder (`rate_window.py::RATE_WINDOW_SPEC`)

All fixed windows enforce static structural invariants in `__post_init__` (`trailing % step == 0`, `trailing >= 4 * step`, `bin % step == 0`, `tick >= bin`, `tick % bin == 0`, `window >= 4 * trailing`, and `tick_count(now) <= 13` via runtime tick-step search).

| `window_key` | Smooth `step` (`weighted`/`cumulative` / `hourly`) | Smooth `trailing` | Discrete `bin` | X `tick` step | Label format | Max sizes (INV-8) |
|---|---|---|---|---|---|---|
| `24h` | `15m` (`300s*3`) / `1h` | `6h` (`360m`) | `1h` | `3h` | `HH:00` (`MM-DD` at `00:00Z`) | ≤ 96 pts, ≤ 25 bins, ≤ 9 ticks |
| `7d` | `1h` / `1h` | `1d` (`1440m`) | `6h` | `1d` (`00:00Z`) | `Mon 14` | ≤ 168 pts, ≤ 29 bins, ≤ 8 ticks |
| `28d` | `6h` | `7d` (`10080m`) | `1d` | `3d` (`DEFAULT_FIXED_ORIGIN`) | `MM-DD` | ≤ 112 pts, ≤ 29 bins, ≤ 10 ticks |
| `30d` | `6h` | `7d` (`10080m`) | `1d` | `3d` (`DEFAULT_FIXED_ORIGIN`) | `MM-DD` | ≤ 120 pts, ≤ 31 bins, ≤ 11 ticks |
| `90d` | `1d` | `7d` (`10080m`) | `1d` | `7d` (`MONDAY_1970_EPOCH`) | `MM-DD` | ≤ 90 pts, ≤ 91 bins, ≤ 13 ticks |
| `all` | Runtime by `span_days = (end - start)/86400`: `1h` (`≤3d`), `6h` (`≤30d`), `1d` (`≤400d`), `7d` Mon (`>400d`) | `6h` (`≤3d`), `1d` (`≤14d`), `7d` Mon (`≤400d`), `28d` Mon (`>400d`) | `1h` (`≤2d`), `6h` (`≤14d`), `1d` (`≤120d`), `7d` Mon (`≤400d`), `1mo` (`>400d`) | Smallest step `>= bin` in `[15m,30m,1h,3h,6h,12h,1d,2d,3d,7d,14d,1mo,2mo,3mo,6mo,1y]` yielding `≤ 13` ticks (short spans ≤ 3h fallback to `min` ticks) | `HH:MM` (<1h), `HH:00`, `MM-DD`, `YYYY-MM`, `YYYY` | **Hard bounds:** ≤ 525 smooth pts, ≤ 125 discrete bins, ≤ 13 ticks |

#### Computation & edge-case invariants

1. **Exact `span` separation & interval inclusion boundaries:**
   - `span.start = now - window` for fixed windows (`requested_hours` set); for `all`, `effective_epoch = min(store_epoch, now)` (or `now - MAX_ALL_DAYS` with `kind="truncated", truncated=True, truncated_at=now - MAX_ALL_DAYS`). Zero-length span (`start >= end`) returns empty arrays + `headline.mean = None` (`zero_span`).
   - Any input event/sample with `t > now` is excluded and counted in `diagnostics.future_excluded` (never panicking on minor clock skew, never polluting `[span.start, now]`).
   - Interval membership rules: an interior interval `(a, b]` excludes `a` and includes `b`; the initial covered interval `[effective_start, b]` (where `effective_start = max(span.start, coverage_start_k)`) **includes its left boundary** so an event sitting exactly at an aligned `store_epoch` is never lost!
   - Smooth instants `t_0 .. t_k` are strictly in-span UTC-aligned instants inside `[span.start, now]` (`align_ceil(span.start, step)` through `align_floor(now, step)`). At `now = 13:47`, `24h` (`15m` step) emits exactly **96** in-span instants: yesterday `14:00` through today `13:45`. The first instant is `align_ceil(span.start)`, never `13:45` yesterday, so no instant falls outside `[span.start, now]` and every instant stays UTC-aligned.
2. **`headline` calculation & `hourly_counts` resolution exception:**
   - `headline.primary_keys`: tuple of keys rolled up into `headline.now`, `headline.mean`, `headline.total` (so opt-in overlays such as `starvation_watchdog` appear in `headline.by_key` without mutating the primary headline).
   - For `weighted_instants` and `cumulative_samples` (`now_basis = "exact_now"`):
     - `eff_start_k = max(span.start, coverage_start[k])`, `eff_end_k = min(now, coverage_through[k])`.
     - `headline.by_key[k].total = sum(covered weights/increments in [eff_start_k, eff_end_k])`.
     - `headline.by_key[k].mean = total / ((eff_end_k - eff_start_k).total_seconds() / rate_scale_seconds)` when `eff_end_k > eff_start_k` and confirmed covered (else `None`).
     - `headline.by_key[k].now`: trailing rate over `(now - trailing, now]` when `eff_start_k <= now - trailing` and `eff_end_k == now` and trailing coverage >= `min_coverage_fraction` (else `None`).
   - For `hourly_counts` (`write_journal.py::get_memory_ops`, `now_basis = "last_complete_hour"`):
     - `last_complete = align_floor(now, 1h)` (`now_as_of = last_complete.isoformat()`).
     - `headline.now` sums confirmed hours in `(last_complete - trailing, last_complete]` divided by `trailing_hours` (requiring all hours covered, no `None` hours).
     - Reader queries **31 hourly buckets** (`align_floor(now - 30h, 1h)` through `align_floor(now, 1h)`) so `headline.now` and the earliest `24h` smooth instant both have complete `6h` support, while `headline.total`, `headline.mean`, `totals`, and `by_operation` reconcile strictly over the displayed `[span.start, now]` interval! Uncovered or unreadable hours hold `count = None` and emit `source_unavailable` holes.
3. **Producer coverage (`coverage_start` / `coverage_through`) & holes:**
   - Every window (not only `all`) honors per-key or shared `coverage_start` and `coverage_through`.
   - Any smooth instant or discrete bin ending before `coverage_start[k]` emits `None` (`holes[].reason = "no_producer"`, or `"retention_horizon"` when clamped to `MAX_RETENTION`), any point past `coverage_through[k]` emits `None` (`"source_lag"`), any point on an `unavailable_keys` key emits `None` (`"source_unavailable"`), and on `all` any smooth instant `t_i < max(span.start, coverage_start_k) + trailing` emits `None` (`"trailing_warmup"`). Precedence: `source_unavailable > no_producer > retention_horizon > source_lag > collector_gap > trailing_warmup > zero_denominator`.
   - Discrete bins intersect `[edge.start, edge.end]` with `[eff_start_k, eff_end_k]` to compute exact `covered_seconds` and `covered_fraction`. `sum(bin.counts for covered bins) == total` (raw conservation!). When `0 <= covered_fraction < min_partial_exposure` (`0.10`): emit `value = None`, `partial = True`, `insufficient_exposure = True`, `projected_value = ...` if `covered_seconds > 0`. When `covered_fraction >= 0.10`: normalize `value = counts * (rate_scale_seconds / covered_seconds)`.
4. **Cumulative Burndown rules (`cumulative_samples`) & fleet aggregation honesty:**
   - `signed=True` uses `net_signed` (`end_val - start_val`); `signed=False` uses `net_clamped` (counting reopens in `diagnostics.reopens` rather than injecting negative spikes).
   - Gap & reset detection uses `sample_cadence` evaluated at each boundary's age `(now - sample.at)`: a gap `> 2.0 * expected_cadence(age)` (or missing predecessor sample within `2.0 * cadence` before an interval) produces `None` (`collector_gap`) rather than dumping multi-hour backlog progress onto the returning point.
   - Multi-project aggregates (`BurnTab`) compute each project's covered increments independently **before** summing covered projects per instant/bin; if any project in the aggregate has a gap at `t_i` while another is measured, either emit `None` when majority/configured project is missing or mark the aggregate `DatumState.LOWER_BOUND` naming the missing project(s). Never invent completions when a project joins mid-window.
5. **Derived ratios (`RatioSpec`):**
   - Requires `num_key` and `den_key` evaluated over aligned intervals. `RatioSpec` outputs emit `None` (`zero_denominator`) when denominator sum == 0, propagate holes from numerator/denominator (`source_unavailable`, `no_producer`, etc.), set `headline.now = sum_num_trailing / sum_den_trailing` and `headline.mean = total_num / total_den` (ratio of totals, never mean of bucket ratios).
6. **Stacking sign invariant:** `build_rate_series` forbids mixing negative/signed series inside a non-zero stack (`ValueError` at construction and `validate_rate_series` rejection).
7. **Complete Wire JSON Contract (`RateSeries.to_wire()` inside `Datum.to_wire()`, consumed by PRD 2 `PIN_THROUGHPUT`):**
   ```json
   {
     "schema_version": 1,
     "span": {
       "start": "2026-12-11T14:00:00+00:00",
       "end": "2026-12-18T14:00:00+00:00",
       "kind": "window",
       "requested_hours": 168.0,
       "truncated": false,
       "truncated_at": null
     },
     "unit": "tasks/day",
     "signed": false,
     "ticks": [
       {"at": "2026-12-12T00:00:00+00:00", "label": "Sat 12"},
       {"at": "2026-12-18T00:00:00+00:00", "label": "Fri 18"}
     ],
     "smooth": {
       "step_minutes": 60,
       "trailing_minutes": 1440,
       "instants": ["2026-12-11T14:00:00+00:00", "..."],
       "series": [
         {
           "key": "operator",
           "values": [null, null, 2.0, "..."],
           "holes": [{"start": "2026-12-11T14:00:00+00:00", "end": "2026-12-13T00:00:00+00:00", "reason": "no_producer"}]
         },
         {"key": "main_health_fix", "values": [null, null, 1.0, "..."], "holes": ["..."]},
         {"key": "starvation_watchdog", "values": [null, null, 0.5, "..."], "holes": ["..."]}
       ]
     },
     "bins": {
       "width_minutes": 360,
       "edges": [
         {"start": "2026-12-11T12:00:00+00:00", "end": "2026-12-11T18:00:00+00:00", "covered_seconds": 14400.0, "covered_fraction": 0.6667, "partial": true, "insufficient_exposure": false}
       ],
       "series": [
         {"key": "operator", "values": [3.0, "..."], "counts": [0.5, "..."], "projected_values": [3.0, "..."], "holes": []},
         {"key": "main_health_fix", "values": ["..."], "counts": ["..."], "projected_values": ["..."], "holes": []},
         {"key": "starvation_watchdog", "values": ["..."], "counts": ["..."], "projected_values": ["..."], "holes": []}
       ]
     },
     "headline": {
       "primary_keys": ["operator", "main_health_fix"],
       "now": 4.0,
       "mean": 3.1,
       "total": 16.0,
       "trailing_minutes": 1440,
       "now_basis": "exact_now",
       "now_as_of": "2026-12-18T14:00:00+00:00",
       "mean_span_seconds": 446400.0,
       "coverage_state": "partial_producer",
       "by_key": {
         "operator": {"now": 3.0, "mean": 2.5, "total": 13.0, "coverage_start": "2026-12-13T10:00:00+00:00", "coverage_through": "2026-12-18T14:00:00+00:00", "state": "fresh"},
         "main_health_fix": {"now": 1.0, "mean": 0.6, "total": 3.0, "coverage_start": "2026-12-13T10:00:00+00:00", "coverage_through": "2026-12-18T14:00:00+00:00", "state": "fresh"},
         "starvation_watchdog": {"now": 0.5, "mean": 0.2, "total": 1.0, "coverage_start": "2026-12-13T10:00:00+00:00", "coverage_through": "2026-12-18T14:00:00+00:00", "state": "fresh"}
       }
     },
     "marks": [],
     "diagnostics": {"future_excluded": 0, "non_finite_excluded": 0, "reopens": 0}
   }
   ```

### C2 — Frontend Modules (`rate_axis.js`, `rate_bars.js`, `chart_marks.js`, `persisted_state.js`, `rate_card.jsx`)

1. **`rate_axis.js` (`window.DF_RATE_AXIS`, `RATE_AXIS_API`, zero DOM/React):**
   - Owns `parseUtcMs(isoStr)`, `tickFractions(span, ticks)`, `niceRateYGeom(rawMin, rawMax, {unit, signed})`, `formatRateValue(val, unit)` (2 significant digits when `0 < |val| < 1`; preserves decimals for `unit === 'ratio'`), `formatSpanCaption(rateSeries, mode)`, `headlineReading(datum, opts)`, `projectRateMode(rateSeries, mode)`, `evalRateAlerts(headline, datum, alerts)`, `rateSeriesReader(raw, receipt, endpointKey)`.
   - Owns exact UTC-instant smooth & area SVG path geometry (`smoothSeriesPaths`, `stackedAreaFractions`) mapping every instant `(parseUtcMs(t) - startMs) / spanMs` linearly into `[0, width]` over `[span.start, span.end]`, splitting paths across `null` holes cleanly, keeping signed baselines anchored strictly at `y(0)`, clamping negative/positive series in signed mode (refusing mixed signed series inside a `stack`), and positioning line overlays at bin midpoints `[start, end]` when `mode === 'bins'`.
2. **`rate_bars.js` (`window.DF_RATE_BARS`, `RATE_BARS_API`, zero DOM/React):**
   - Exports `stackedBarRects(visibleStacks, edges, geom)`: maps each edge's `[start, end]` instants onto X-fractions over `[span.start, span.end]`; stacks non-negative keys upward from `y(0)`; supports single-series negative bars extending cleanly downward from `y(0)`; omits `null` holes without drawing zero slabs; tags `partial` and `insufficientExposure` rects for SVG diagonal hatch `<pattern>` + exact tooltip exposure percentages.
3. **`chart_marks.js::instantMarks(span, marks)`:**
   - Parses aware UTC instants via `DF_RATE_AXIS.parseUtcMs` (or self-contained ISO UTC helper matching it), returns `{visible: [{key, kind, label, fraction, at}], omittedOutOfWindow: int}` so out-of-window markers never vanish silently.
4. **`persisted_state.js::useSharedPersistedState(storageKey, defaultValue, opts)`:**
   - Adds module-level subscriber map keyed by `storageKey` (with optional `validate` predicate and safe cleanup) over existing `readPersisted` / `writePersisted` policy, so toggling `df.rate.mode` updates every currently mounted `RateCard` immediately without touching local-only `usePersistedState` callers.
5. **`rate_card.jsx` (`window.DF_RATE_CARD = { RateCard }`):**
   - Props: `{ title, rateDatum, seriesSpec, modeKey = 'df.rate.mode', defaultMode = 'smooth', alerts = [], height = 200, emptyText }`.
   - `seriesSpec`: `[{ key, label, kind: 'area'|'line', stack?: string|null, tone, optIn?: boolean, defaultVisible?: boolean }]`. (Color tokens resolved cleanly from `PALETTE` and CSS tokens `--fg-0`..`--fg-3`, `--line`, `--bad`, `--warn`.)
   - `alerts`: declarative specs `[{ key, metric: 'total'|'now', op: 'gt'|'gte', threshold, tone, label, unknownTone?, unknownLabel? }]` evaluated against `headline.by_key[key]` and never silently cleared when `datum.state === 'unknown'` or key coverage state is `unknown`.
   - Renders header (`title`, `Smooth | Bins` `Segmented` control, opt-in overlay chips, insufficient-history caption + local `Switch to Bins` button when `< 2` plottable smooth points), prominent `.rate-headline-val` + `.rate-headline-cap` + secondary `mean` + `Datum` `Pip` + alert badges, and SVG sharing `charts.jsx::PLOT_PAD` + `charts.jsx::Markers` (`instantMarks`) + hole legends/banners.
   - Registration contract: `index.html` (`rate_axis.js`, `rate_bars.js` before `chart_marks.js` / JSX; `rate_card.jsx` after `scheduler_utils.jsx` and before `tab_overview.jsx`), `classic_script_scope.test.mjs::EXPECTED_WINDOW_GLOBALS`, `test_index_html.py::_MODULE_EDGES`.

---

## 6. Boundary-Test Sketch (B+H)

Owned by integration gate leaf **ω** (`dashboard/tests/test_rate_card_boundary.py` + `dashboard/tests/boundary_js/rate_card.test.mjs`, intentionally placed outside `dashboard/tests/js/boundary_*.test.mjs` so neither `test_graph_layout_js.py` nor `test_boundary_js.py` double-collects it), driving real SQLite stores → real FastAPI routes → real `data.js::refreshOne` → real mounted tabs in jsdom:

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 1 | Merge Queue 24h UTC alignment, exact span & `now != mean` | Real `runs.db` fixture with non-uniform landings (clustered in last 2h vs earlier 20h); injected `now = 2026-12-18T13:47:00Z` | `/api/v2/dashboard/merge-queue?window=24h` returns `span.start = 2026-12-17T13:47:00Z`, 96 UTC-aligned 15m instants (`:00/:15/:30/:45`), ticks on `3h` boundaries, `headline.now != headline.mean`, raw `sum(bin.counts) == total`; mounted `MergeTab` renders large `now`, secondary `mean`, and toggles `Smooth \| Bins` without calling `fetch`. |
| 2 | `window=all` observed span, warm-up hole & 3-day `<7d` state | Store A (`store_epoch` 30d ago, 28d active); Store B (`store_epoch` 3d ago) | Store A: `span.kind == "observed"`, denominator ~30d (not 3650d), first 7d of `smooth` carry `null` (`trailing_warmup`). Store B: all smooth points `null`; mounted `RateCard` shows observed `mean`/`total` and working local `Switch to Bins` without overwriting saved `df.rate.mode`. |
| 3 | Partial-bin normalization, `<10%` exposure floor & `hourly_counts` resolution | `write_journal` fixture at `14:15:00Z` (250 ops `[14:00, 14:15)`, 31 hourly buckets) + micro-edge fixture at `14:00:01Z` (1 op in 1s, `0.03%` exposure) | At `14:15Z`, newest bin carries `partial: true, covered_fraction: 0.25, value: 1000.0, counts: 250`, `headline.now` reports `last_complete_hour` (`14:00Z`), `OverviewTab` & `MemoryTab` both render hatched `25%` bin; at `14:00:01Z`, micro-edge sets `insufficient_exposure: true, value: null` (zero `3600×` spike). |
| 4 | Costs 24h sub-day `$/day`, all-attempt sum & `all` observed span | `invocations` rows across 14d with multi-attempt (`returned=0` $2 + `returned=1` $3), `$0.0` evidence, and negative credit | `/costs?window=24h` serves multi-point `$/day` rate (`24h` no longer 1 point) summing `$5` at individual completion times; `/costs?window=all` uses 14d epoch without 3,650 zeros; `CostsTab` preserves raw `$` `summary.total`/`today` alongside `Spend trend` `RateCard`. |
| 5 | Burndown signed delta, retention cadence, gap holes & `OrchTab` bins | `burndown.db` with 4h missing snapshot gap + shrinking pending backlog + 24h UTC-midnight split; 90d retention downsampled >7d rows | Gap points emit `null` (`collector_gap`), backlog change draws `< 0` zero-baseline axis, `BurnTab` removes client smoothing chip and uses exact 24h span, older >7d hourly rows show healthy coverage under age-dependent `sample_cadence`, `OrchTab` defaults to `bins` honoring served Burndown `WINDOW`. |
| 6 | Escalation Analytics ratio, unreadable DB vs `Σdone==0`, `Origin` stack & `instantMarks` | Archive with zero-churn day holding a regime marker (`14:30Z`), 24h churn lookback, project with `Σdone==0`, project with unreadable `runs.db` | Zero-churn day stays on dense UTC axis with marker rendered at exact instant (`omittedOutOfWindow` reported cleanly); `Σdone==0` emits `null` (`zero_denominator`) without rounding `ratio`; unreadable `runs.db` flips ONLY `esc_per_done_rate` to `DatumState.UNKNOWN` (naming project & reason) while `Churn` and `Origin` stay `FRESH`; `OriginPanel` renders stacked area & stacked bars with consistent top-6 + `other` order. |
| 7 | `useSharedPersistedState`, missing coverage & fleet payload budgets | Two mounted `RateCard`s (`MergeTab` + `BurnTab`), missing-coverage project (`no_producer` / `UNKNOWN`), full synthetic fleet (`_payload_fleet.py`) + `classic_script_scope.test.mjs` + `test_index_html.py` | Toggling `Smooth \| Bins` on one card synchronizes the sibling sharing `df.rate.mode` (leaving `OrchTab` `df.rate.mode.orch` isolated); unreadable card shows `—` + preserved warning state; all updated `payload_budgets.json` entries pass slack rules and all classic scripts load cleanly in one VM context. |

*(PRD 2-specific `PIN_THROUGHPUT` opt-in `+watchdog` + `main_health_fix` alert pill integration is tested end-to-end against real Pin Queue producer rows in PRD 2's §6 gate `ω`.)*

---

## 7. Pre-conditions & Verified G3 Substrate (`a9a30f76d2`)

### Verified on-main substrate

| Capability | G3 pointer | Role |
|---|---|---|
| Bucket/trailing ladders & alignment | `grep:dashboard/src/dashboard/data/merge_queue.py::BUCKET_LADDER` `grep:dashboard/src/dashboard/data/merge_queue.py::TRAILING_WINDOW_LADDER` `grep:dashboard/src/dashboard/data/merge_queue.py::_align_bucket` | Migrated into `rate_window.py` |
| Landing instants reader | `grep:shared/src/shared/quality_series/landings.py::recorded_landing_instants` | Feeds Merge Queue `WeightedInstant`s |
| Earliest timestamp & runs queries | `grep:shared/src/shared/runs_read/query.py::decode_first_timestamp` `grep:shared/src/shared/runs_read/task_results.py::task_results_in_window` | Epoch precedent & completed task instants |
| Datum envelope & validation | `grep:dashboard/src/dashboard/data/datum.py::Datum` `grep:dashboard/src/dashboard/data/datum.py::validate_datum` | Wraps every served `RateSeries` |
| Window parser & echo | `grep:dashboard/src/dashboard/api/window.py::_WINDOW_DAYS` `grep:dashboard/src/dashboard/api/window.py::with_window` `grep:dashboard/src/dashboard/api/burndown.py::_BURNDOWN_WINDOWS` `grep:dashboard/src/dashboard/api/burndown.py::api_burndown` | Supplies `window.served` & echo |
| Costs store & retention | `grep:shared/src/shared/cost_store.py::CostStore` `grep:dashboard/src/dashboard/data/retention.py::apply_retention` | All-attempt cost query home & `7d/90d` cadence |
| Existing surface readers & shapers | `grep:dashboard/src/dashboard/data/burndown.py::get_burndown_series` `grep:dashboard/src/dashboard/data/costs.py::get_cost_trend` `grep:dashboard/src/dashboard/data/write_journal.py::get_memory_ops` `grep:dashboard/src/dashboard/data/escalation_analytics.py::_workflow_block` `grep:dashboard/src/dashboard/data/redux_api.py::_shape_landing_rate` | Adapters into `rate_series.py` |
| Escalation corpus route | `grep:dashboard/src/dashboard/api/escalations.py::api_escalation_analytics` | Serves memoized `by_window` analytics |
| Frontend chart/datum primitives | `grep:dashboard/src/dashboard/static/redux/chart_marks.js` `grep:dashboard/src/dashboard/static/redux/charts.jsx` (`PLOT_PAD`, `Markers`, `MarkedChart`) `grep:dashboard/src/dashboard/static/redux/tabs.jsx` (`MergeTab`, `BurnTab`, `OrchTab`, `MemoryTab`, `CostsTab`) `grep:dashboard/src/dashboard/static/redux/tab_overview.jsx` `grep:dashboard/src/dashboard/static/redux/tab_escalation_analytics.jsx` | Extended (`instantMarks`) & adopted across surfaces |
| Client Datum, prefs & harness | `grep:dashboard/src/dashboard/static/redux/datum.js` `grep:dashboard/src/dashboard/static/redux/persisted_state.js` `grep:dashboard/src/dashboard/static/redux/shell.jsx` `grep:dashboard/tests/js/dom_harness.mjs` `grep:dashboard/tests/js/classic_script_scope.test.mjs` `grep:dashboard/tests/test_index_html.py::_MODULE_EDGES` `grep:dashboard/tests/test_boundary_js.py::test_the_boundary_suite_covers_every_sketch_row` | Synchronized prefs, script registration & test substrate |

### Pre-conditions for activating

- **`T-14518`** (`in-progress`): lands `(24, 360)` tier in `merge_queue.py::TRAILING_WINDOW_LADDER`; PRD 1 **α** depends on `T-14518`.
- **Pending S22 tasks** (`plans/review-all-s22-dashboard-readers-and-aggregation-prd.md`): leaves depend explicitly on owning S22 tasks (`θ` `T-9852`, `ι` `T-9853`, `γ1` `T-9791`, `ε` `T-9818`, `λ` `T-9864`, `ν` `T-9868`, `ξ2` `T-9874`, `π2`–`π6` `T-9881/9884/9885/9886/9887`, `π8` `T-9889`, `ο` `T-9892`).

---

## 8. Cross-PRD Relationship (G4 Seam-Owner Table)

| Other PRD / Task | Direction | Seam mechanism | Owner | Status |
|---|---|---|---|---|
| `plans/dashboard-tasks-pin-queue-overhaul-prd.md` (PRD 2) | produces | `rate_series.py::build_rate_series` (incl. `coverage_start`, `coverage_through`, `primary_keys`, `rate_series_datum`), `RateSeries` wire schema, `rate_card.jsx::RateCard` (`optIn` overlays + structured `alerts`) | **this PRD** owns builder, validator & `RateCard`; **PRD 2** owns `PIN_THROUGHPUT` producer, caller & `pin_flow_cards.jsx` | paired authoring |
| `T-14518` (Merge Queue 24h `now == mean` fix) | consumes | `merge_queue.py::TRAILING_WINDOW_LADDER` `(24, 360)` tier | `T-14518` lands quick fix; **this PRD α/γ** generalizes into `rate_window.py`'s ladder | `in-progress` |
| `plans/review-all-s22-dashboard-readers-and-aggregation-prd.md` (`θ` `T-9852`, `ι` `T-9853`, `γ1` `T-9791`, `ε` `T-9818`, `λ` `T-9864`, `ν` `T-9868`) | consumes | `shared.runs_read`, `cost_store.py`, `api/costs.py`, `memory_readings.js`, S15 C4 hourly counters, `burndown.py` discovery | **S22** owns SQL migrations & router extraction; **this PRD** sequences `γ/δ/ε/ζ/η` behind their respective S22 tasks | `pending` |
| `plans/review-all-s22-dashboard-readers-and-aggregation-prd.md` (`ξ2` `T-9874`, `π2`–`π6` `T-9881/9884/9885/9886/9887`, `π8` `T-9889`, `ο` `T-9892`) | consumes | `?v=` revalidation & conversion of Python source-text chart/index tests | **S22** owns test conversions; **this PRD** writes jsdom/node tests only for frontend behavior and orders adoption behind owning `π` tasks | `pending` |
| `plans/quality-dashboard-prd.md` | shares substrate | `chart_marks.js` (`Markers`, `PLOT_PAD`) | **this PRD** adds `instantMarks` additively without altering `dateLabelMarks` or landing-ordinal helpers | `shipped` |

---

## 9. Design Invariants Walkthrough (G7 — `docs/legibility/design-invariants.md`)

- **INV-1 (`contracts-machine-checked`):** `RateWindowSpec.__post_init__` enforces divisibility & tick bounds; `validate_rate_series` and `validate_datum` validate wire payloads; `classic_script_scope.test.mjs` and `test_index_html.py::_MODULE_EDGES` check JS registration.
- **INV-2 (`structured-facts-at-failure`):** Every hole carries typed `{start, end, reason}`; naive datetimes, negative windows, mixed-sign stacks, and invalid window keys raise naming field and value; unread DBs propagate per-project failure reasons into `Datum`.
- **INV-3 (`corroborate-before-acting`):** Read-only analytics/UI; N/A for state mutations.
- **INV-4 (`storm-escape-required`):** Surfaces repeated source/store read failures cleanly via per-source streaks & `DatumState.UNKNOWN` without silent retries.
- **INV-5 (`no-lockstep-duplication`):** One ladder in `rate_window.py` (retired from `merge_queue.py`); one tick/value formatter & exact-instant path geometry in `rate_axis.js`.
- **INV-6 (`status-matches-liveness`):** N/A.
- **INV-7 (`holds-owned-and-bounded`):** N/A.
- **INV-8 (`loop-thread-occupancy-bounded`):** Hard output bounds (≤ 525 smooth pts, ≤ 125 bins, ≤ 13 ticks); bounded window queries on indexed DB columns (`invocations.completed_at`, `task_results.completed_at`, `snapshots(project_id, ts)`); DB read + sort + `build_rate_series` + `validate_rate_series` execute inside bounded `asyncio.to_thread` worker pools (zero event-loop computation).
- **INV-9 (`one-fact-one-home`):** Backing stores keep single homes; `RateSeries` is purely derived with `Datum.as_of` & `span`; `df.rate.mode` synchronized via `useSharedPersistedState`.
- **INV-10 (`guards-exercise-behaviour`):** All frontend tests execute real JS/JSX under `node --test` and jsdom; Python backend & route tests drive real SQLite fixtures and real `validate_rate_series`. Zero new Python source-text assertions.
- **INV-11 (`no-silent-fail-soft`):** Missing/pre-producer/retention intervals emit `null` holes (`no_producer`, `trailing_warmup`, `retention_horizon`, `collector_gap`, `zero_denominator`, `source_lag`, `source_unavailable`); `< 0.10` partial edges stay out of autoscaling (`insufficient_exposure: true`); `instantMarks` reports `omittedOutOfWindow`; `DatumState.UNKNOWN` never flips alert badges green.
- **INV-12 (`exceptions-owned-or-ratified`):** Zero new exemptions or budget allowlists; every changed route updates `payload_budgets.json` append-only with verified `_payload_fleet.py` measurements.
- **INV-13 (`readers-prove-their-producer`):** Pre-producer / empty-store epochs stay `unknown` / `no_producer` (never fabricated zero); hourly resolution limits explicitly stated and captioned (`now_basis: "last_complete_hour"`).
- **INV-14 (`sampler-vocabulary-one-table`):** Load sampler `METRIC_GROUPS` untouched.
- **INV-15 (`scheduling-state-survives-restart`):** No scheduling state touched.
- **INV-16 (`lane-budgets-exceed-verify-timeouts`):** No merge-lane timing budgets touched.

---

## 10. Decomposition Plan

Sized per `.claude/skills/prd/project.md` (`~500–3,000` changed LOC target; `metadata.execution_path="leaf_owner"` ONLY when expected scope `≤ ~1,500 LOC` and declared files `≤ 12`; larger cohesive units stay `pipeline`). **All same-file edits across PRD 1 and PRD 2 are strictly serialized by explicit dependency edges.**

| Label | Title | Exact declared files | Count / Path | Prereqs | Consumer / Observable signal (G2) |
|---|---|---|---|---|---|
| **α** | Pure backend `rate_series.py` builder, typed UTC ladder, validation & adapter | `dashboard/src/dashboard/data/rate_series.py`, `dashboard/tests/test_rate_series.py` | ~950 LOC, 2 files (`leaf_owner`) | `T-14518` | Intermediate → unlocks **γ–η** and PRD 2 **γ**. Unit/property tests pass for exact span vs UTC grid, interval boundaries, `FixedStep`/`CalendarStep`, `coverage_start`/`coverage_through`, `MIN_PARTIAL_COVERAGE_FRACTION`, age-dependent `sample_cadence`, `RatioSpec`, `HourlyCount`, `validate_rate_series`, and `rate_series_datum`. |
| **β** | Shared frontend `rate_axis.js`, `rate_bars.js`, `instantMarks`, `useSharedPersistedState` & `RateCard` | `static/redux/{rate_axis.js,rate_bars.js,chart_marks.js,persisted_state.js,rate_card.jsx,styles.css,index.html}`, `tests/js/{rate_axis,rate_bars,chart_marks,persisted_state,render_rate_card}.test.mjs`, `tests/js/classic_script_scope.test.mjs`, `tests/test_index_html.py` | ~1,450 LOC, **14 files** (`pipeline`) | S22 `ξ2` (`T-9874`), S22 `π8` (`T-9889`) | Intermediate → unlocks **γ–η** and PRD 2 **δ/ε1**. Passes `node --test` + jsdom render of smooth/bins toggle, exact-instant curves/stacks/bars, `<10%` unscaled partial stubs, `<7d` warm-up switcher, `useSharedPersistedState` cross-card sync, structured alert pills, `instantMarks`, and script load order. |
| **γ** | Adopt `RateCard` on Merge Queue `Throughput` | `data/merge_queue.py`, `api/merge_queue.py`, `data/redux_api.py`, `static/redux/{merge_queue.js,tabs.jsx}`, `payload_budgets.json`, `tests/{test_merge_queue_data.py,test_redux_api.py,test_datum_access_paths.py,test_boundary_js.py,_payload_fleet.py}`, `tests/js/{wire_fixtures.mjs,merge_queue.test.mjs,boundary_window.test.mjs,render_ops_tabs.test.mjs,render_merge_rate.test.mjs}` | ~1,000 LOC, **16 files** (`pipeline`) | **α**, **β**, **PRD 2 γ** (serializes `payload_budgets.json`/`_payload_fleet.py`), `T-14518`, S22 `θ` (`T-9852`), S22 `π3` (`T-9884`), S22 `π6` (`T-9887`) | Intermediate → unlocks **δ, ω**. **Signal:** `/api/v2/dashboard/merge-queue?window=24h` and `all` serve UTC-aligned `RateSeries` with observed-span `mean` (`now != mean`), `MergeTab` renders `RateCard`, legacy ladder removed from `merge_queue.py`, budget sweep passes. |
| **δ** | Adopt `RateCard` on Costs `Spend trend` (`$/day` weighted instants) | `shared/src/shared/cost_store.py`, `data/costs.py`, `api/costs.py`, `data/redux_api.py`, `static/redux/{spend_readings.js,tabs.jsx}`, `payload_budgets.json`, `tests/{test_costs_data.py,_payload_fleet.py}`, `tests/js/{wire_fixtures.mjs,render_costs_rate.test.mjs}` | ~850 LOC, **11 files** (`leaf_owner`) | **γ**, S22 `ι` (`T-9853`), S22 `ν` (`T-9868`) | Intermediate → unlocks **ε, ω**. **Signal:** `/costs?window=24h` serves multi-point `$/day` curve + 1h bins (all attempts summed); `/costs?window=all` spans observed `MIN(completed_at)`; `CostsTab` renders `RateCard` while preserving raw `$` summary/donut figures. |
| **ε** | Adopt `RateCard` on Burndown `Velocity` & Orchestrators `Closed / day` | `data/burndown.py`, `api/burndown.py`, `data/redux_api.py`, `static/redux/{burndown_bands.js,tabs.jsx}`, `payload_budgets.json`, `tests/{test_burndown_data.py,_payload_fleet.py}`, `tests/js/{wire_fixtures.mjs,burndown_bands.test.mjs,render_burndown_rate.test.mjs}` | ~1,150 LOC, **11 files** (`leaf_owner`) | **δ**, **PRD 2 γ**, S22 `π3` (`T-9884`), S22 `π2` (`T-9881`) | Intermediate → unlocks **ζ, ω**. **Signal:** `BurnTab` renders `Completion rate` & signed `Backlog change` `RateCard`s, binds aggregate & summary sparks to served `smooth` values, retires client smoothing chip; `OrchTab` `Closed / day` defaults to discrete `bins` honoring served Burndown `WINDOW` echo. |
| **ζ** | Adopt `RateCard` on Memory `Reads vs writes` & Overview `Activity timeline` | `data/write_journal.py`, `data/redux_api.py`, `static/redux/{memory_readings.js,tabs.jsx,tab_overview.jsx}`, `payload_budgets.json`, `tests/{test_write_journal.py,test_memory_graphs.py,_payload_fleet.py}`, `tests/js/{wire_fixtures.mjs,memory_readings.test.mjs,render_memory_rate.test.mjs}` | ~750 LOC, **12 files** (`leaf_owner`) | **ε**, S22 `γ1` (`T-9791`), S22 `ε` (`T-9818`), S22 `π4` (`T-9885`), S22 `π2` (`T-9881`) | Intermediate → unlocks **η, ω**. **Signal:** 31-hour query serves complete-hour `headline.now` (`through HH:00 UTC`) + `>=10%` normalized newest partial bin; both `OverviewTab` and `MemoryTab` render shared `MEMORY_OPS.rate` `RateCard` captioned `last 24h`. |
| **η** | Adopt `RateCard` on Escalation Analytics (`Churn`, `Esc/done`, `Origin` stack) | `data/escalation_analytics.py`, `api/escalations.py`, `data/redux_api.py`, `static/redux/{escalation_views.js,tab_escalation_analytics.jsx}`, `payload_budgets.json`, `tests/{test_escalation_analytics.py,_payload_fleet.py}`, `tests/js/{wire_fixtures.mjs,render_esc_analytics_rate.test.mjs}` | ~1,150 LOC, **10 files** (`leaf_owner`) | **ζ**, **PRD 2 α1** (transitively via `γ → PRD 2 γ`), S22 `θ` (`T-9852`), S22 `π5` (`T-9886`) | Intermediate → unlocks **ω**. **Signal:** Memoized `/escalation-analytics` `by_window` serves `Churn`, `esc_per_done_rate` (`task_results_in_window`), and `Origin` stacked series; `instantMarks` renders zero-churn regime markers; unreadable `runs.db` flips only `esc_per_done_rate` to `UNKNOWN`. |
| **ω** | B+H integration gate: unified `RateCard` end-to-end boundary suite | `dashboard/tests/test_rate_card_boundary.py`, `dashboard/tests/boundary_js/rate_card.test.mjs` | ~750 LOC, 2 files (`leaf_owner`) | **η** | **PRD Signal Leaf (Consumer: Leo & PRD 2 ω):** executes all 7 §6 scenarios end-to-end from real SQLite stores → real FastAPI routes → `data.js::refreshOne` → real mounted tabs in jsdom (`MergeTab`, `BurnTab`, `OrchTab`, `OverviewTab`, `MemoryTab`, `CostsTab`, `EscalationAnalyticsTab`). |

---

## 11. Out of Scope

- **Non-rate charts:** Performance latency percentiles & histograms, Quality landing-ordinal charts, Curator percentiles, Memory-evals per-run sparks, Recon latency sparks, Scheduler heatmap, Escalation Analytics 100%-normalized tier-mix / ECDF / flow diagram, Merge Queue Outcomes donut, and Burndown cumulative Status-Mix stock chart.
- **`StatTile` inline mini-sparks:** Remain compact `Sparkline`s in v1 (`BurnTab`'s summary & `Net velocity` sparks consume `completion_rate.smooth` directly).
- **Memory ops windows > 24h:** Deferred until a rolled-up `write_ops` table exists (D5).
- **Aggregate cross-project Merge Queue throughput card:** Merge Queue stays per-project in v1.
- **Pinned Throughput producer & Tasks tab wiring:** Owned by PRD 2 (`plans/dashboard-tasks-pin-queue-overhaul-prd.md`).

---

## 12. Open Questions (Tactical Only)

1. **Exact visual styling of `.rate-card` typography, hatch `<pattern>` density, and insufficient-history banner copy:** Tune within `styles.css` CSS tokens (`--fg-0`..`--fg-3`, `--line`, `--bad`, `--warn`) during leaf **β**.
