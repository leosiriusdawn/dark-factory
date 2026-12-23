// merge_queue.js — the CLIENT twin of dashboard/src/dashboard/data/merge_queue.py,
// and the ONE reader of the /merge-queue Datums — in_queue, recent_total,
// depth (the attempts tile's spark), landing_rate, attempts, chains, verifies
// and verifying_now — and of each queued row's enqueue instant. MergeTab's tiles,
// pips and captions, its "Verifying now" panel (merge_chains.jsx), its "Recent
// verifies" panel (merge_verifies.jsx), the Overview live feed and the rail
// badge all read them
// here, so no two of them can disagree. Named for its server twin (the
// datum.js precedent).
//
// verifying_now is NOT a runs.db read: it is the live get_merge_queue probe's
// projection (dashboard/src/dashboard/data/merge_chains.py::project_verifying_now),
// stamped at the probe instant, unknown with the probe's reason when the probe
// failed or the orchestrator predates task 5371.
//
// A PLAIN-JS CLASSIC SCRIPT, NOT A .jsx MODULE, so its decisions are
// EXECUTABLE: dashboard/tests/js/merge_queue.test.mjs runs what no harness here
// can run inside a .jsx body. pins_recovery.js's header holds the CANONICAL
// statement of why.
//
// LOAD CONTRACT. It destructures window.DF_DATUM at module scope with no
// fallback, so index.html loads it after datum.js and before every JSX consumer
// (test_index_html.py pins the order). A browser classic `<script>` assigns
// `window.DF_MERGE_QUEUE`; node requires the same file as CommonJS once its test
// has put DF_ENDPOINT_STALENESS on a window shim.
//
// THE CLIENT NEVER ALTERS A SERVED COUNT. Each project's `in_queue` is the
// server's Datum — the live probe, or its own sampled history's last value,
// stale and saying why — and its `recent_total`, `depth`, `landing_rate`,
// `attempts`, `chains` and `verifies` are its runs.db window reads, unknown when that read failed. The
// only envelopes built here are datum.js's own: a receipt stamp, an unknown
// placeholder, and a combined total. A lower-bound total over the readable
// projects that names the unread ones is a combination, not an alteration.
//
// A RUNS.DB TOTAL'S SCOPE IS THE PROJECTS WITH A RUNS.DB FILE. A project served
// `runs_db_present: false` has no runs.db to read, now or ever, so it is
// outside every attempts and latency total and spark rather than
// a hole that blanks them for good. A runs.db that exists but did not read IS
// a hole: its own datum says why.
//
// AN IN-QUEUE TOTAL'S SCOPE IS THE PROBED PROJECTS. A project served
// `live_probe_configured: false` has no queue this dashboard can read (a
// configured root may run no orchestrator), so it is outside every in-queue
// total and spark. A probed project whose probe fails stays in scope: with a
// sample in its history it counts stale, and without one (a stopped
// orchestrator) it is a hole. The two scopes are independent: the probe has no
// bearing on runs.db, nor runs.db on the probe.
//
// A HOLE IN SCOPE MAKES A TOTAL A LOWER BOUND. The in-queue, attempts and
// worst-p95 totals combine monotonically (a sum, a max), so the readable
// projects' total is a true '≥' of the whole: it is served lower_bound and
// totalHint names the unreadable projects. The chains Datum joins no total: its
// rates are per project, and one pooled over several projects would hide how
// they differ. Nor does the verifies Datum: its lists and window totals are
// drawn per project, in each project's own Recent verifies panel.
//
// SPARKS KEEP THE BLANK-ON-HOLE RULE. A spark over only the readable projects
// draws a dip that never happened, and a shape has no '≥' to carry.

// Module scope, no fallback, RENAMED — see the CANONICAL note in datum.js's
// header.
const {
  servedDatum: servedQueueDatum,
  unknownDatum: unknownQueueDatum,
  lowerBoundCombinedDatum: lowerBoundQueueDatums,
  missingParts: missingQueueParts,
  datumView: viewOfQueueDatum,
  EM_DASH: QUEUE_EM_DASH,
} = window.DF_DATUM;

// data.js registers MERGE_QUEUE as PLAIN, so the in_queue Datums inside it
// arrive carrying no receipt of their own; this endpoint's receipt stamps them.
const MERGE_QUEUE_ENDPOINT = '/api/v2/dashboard/merge-queue';

const QUEUE_NOT_YET_FETCHED = 'not yet fetched';

// What the Deep chains card shows for a measured window that exercised no deep
// chain, or no single verify: a reading of its own, never '0%' or a dash.
const NO_DEEP_CHAINS = 'no deep chains';
const NO_DEEP_CHAINS_CAPTION = 'no deep chains in this window';
const NO_SINGLE_VERIFIES = 'no single verifies';

function queueReceipts(data) {
  return data.__receipt || {};
}

function queueEntries(data) {
  return data.MERGE_QUEUE || {};
}

// `projects` null means every project the payload carries; a project whose
// entry serves *flag* false is outside the scope. A project the payload does
// not carry stays in scope, so a total over it is a hole.
function scopeFlagged(data, projects, flag) {
  const entries = queueEntries(data);
  return (projects === null ? Object.keys(entries) : projects).filter(project => {
    const entry = entries[project];
    return !entry || entry[flag] !== false;
  });
}

function queueScope(data, projects) {
  return scopeFlagged(data, projects, 'live_probe_configured');
}

function runsDbScope(data, projects) {
  return scopeFlagged(data, projects, 'runs_db_present');
}

// *project*'s served *field* Datum, stamped with this endpoint's receipt.
function projectServed(data, project, field) {
  const entry = queueEntries(data)[project];
  const why = entry
    ? 'the /merge-queue entry for ' + project + ' has no ' + field + ' Datum'
    : 'the /merge-queue payload has no entry for ' + project;
  return servedQueueDatum(entry && entry[field], MERGE_QUEUE_ENDPOINT, why, queueReceipts(data));
}

function projectInQueue(data, project) {
  return projectServed(data, project, 'in_queue');
}

function inQueueOver(data, projects) {
  if (!queueReceipts(data)[MERGE_QUEUE_ENDPOINT]) return unknownQueueDatum(QUEUE_NOT_YET_FETCHED);
  return lowerBoundQueueDatums(
    queueScope(data, projects).map(project => [project, projectInQueue(data, project)]),
    counts => counts.reduce((sum, n) => sum + n, 0),
    'no project in scope has a live get_merge_queue probe configured',
  );
}

// The tile's spark: the in-scope projects' sampled counts summed label-wise,
// over only the labels EVERY one of them sampled. A label one project missed
// would sum the others alone, drawing a dip that never happened.
function inQueueHistory(data, projects) {
  const series = queueScope(data, projects).map(project => sampledCounts(queueEntries(data)[project]));
  if (series.length === 0) return [];
  const [first, ...rest] = series;
  return [...first.keys()]
    .filter(label => rest.every(counts => counts.has(label)))
    .sort()
    .map(label => series.reduce((sum, counts) => sum + counts.get(label), 0));
}

function sampledCounts(entry) {
  const spark = (entry && entry.active_spark) || {};
  const labels = spark.labels || [];
  const values = spark.values || [];
  return new Map(labels.map((label, i) => [label, Number(values[i]) || 0]));
}

// When a queued row joined the queue: the probe instant its entry's in_queue
// was measured at, less the row's age at that instant. The server serves a
// queued row only beside a reachable probe's fresh in_queue, so the anchor
// exists whenever the row does; a row with no usable age has no instant, which
// is not "just now".
function queuedSince(entry, row) {
  const probedAt = Date.parse(entry && entry.in_queue ? entry.in_queue.as_of : undefined);
  const age = row ? row.age_secs : undefined;
  if (!Number.isFinite(probedAt) || !Number.isFinite(age) || age < 0) return null;
  return new Date(probedAt - age * 1000).toISOString();
}

// How many merges *project*'s window holds; its `recent` rows are capped.
function recentTotal(data, project) {
  return projectServed(data, project, 'recent_total');
}

// Each in-scope project's `reader` Datum, folded by `combine` into a total
// that is a lower bound over a hole; a hole before the endpoint's first receipt.
function runsDbOver(data, projects, reader, combine) {
  if (!queueReceipts(data)[MERGE_QUEUE_ENDPOINT]) return unknownQueueDatum(QUEUE_NOT_YET_FETCHED);
  return lowerBoundQueueDatums(
    runsDbScope(data, projects).map(project => [project, reader(data, project)]),
    combine,
    'no project in scope has a runs.db',
  );
}

// *why*, then *total*'s own reason, so a hole the total read past stays named.
function withTotalReason(why, total) {
  return total.reason ? why + '; ' + total.reason : why;
}

// A tile's hint: what its total covered, then the projects it could not read;
// undefined when there is neither.
function totalHint(total, covered) {
  const missing = missingQueueParts(total);
  const parts = [covered, missing.length > 0 ? missing.join(', ') + ' unreadable' : null].filter(Boolean);
  return parts.length > 0 ? parts.join(' · ') : undefined;
}

// *project*'s merge_attempt counts per bucket over the window, leading empty
// buckets trimmed by the server. It feeds only the attempts tile's spark.
function projectDepth(data, project) {
  return projectServed(data, project, 'depth');
}

// *project*'s landings per day at each point, each over the trailing window the
// server names; leading zero points trimmed by the server.
function projectLandingRate(data, project) {
  return projectServed(data, project, 'landing_rate');
}

// *project*'s window of attempts: ONE read behind the donut and the latency.
function projectAttempts(data, project) {
  return projectServed(data, project, 'attempts');
}

// How many attempts one known attempts value holds: its donut's total.
function attemptCount(attempts) {
  return attempts.outcomes.values.reduce((sum, n) => sum + n, 0);
}

// The attempts summed over `projects` (null: every payload project). A
// measured window with no attempts is a measured 0.
function attemptsOver(data, projects) {
  return runsDbOver(
    data, projects, projectAttempts, parts => parts.reduce((sum, part) => sum + attemptCount(part), 0),
  );
}

// The attempts tile's spark: the in-scope depth series summed per label over
// the union of their labels. Every series is epoch-aligned at one width and
// ends at the same bucket, so a label one series lacks is a leading zero the
// server trimmed, and counts 0 for it. An unread series is no such zero: one
// anywhere in scope blanks the spark rather than draw a dip that never happened.
function attemptsHistory(data, projects) {
  const depths = runsDbScope(data, projects).map(project => projectDepth(data, project));
  if (depths.some(depth => depth.state === 'unknown')) return [];
  const byLabel = new Map();
  for (const { value } of depths) {
    value.labels.forEach((label, i) => {
      byLabel.set(label, (byLabel.get(label) || 0) + (Number(value.values[i]) || 0));
    });
  }
  return [...byLabel.keys()].sort().map(label => byLabel.get(label));
}

// The worst p95 over the in-scope projects whose window holds a timed attempt,
// and how many did. No timed project has no worst centile: a hole, not 0.
function worstP95Over(data, projects) {
  const worst = runsDbOver(data, projects, projectAttempts, worstTimedP95);
  if (worst.state !== 'unknown' && worst.value.timed_projects === 0) {
    return unknownQueueDatum(withTotalReason('no timed merges in this window', worst));
  }
  return worst;
}

function worstTimedP95(parts) {
  const timed = parts.map(part => part.latency.p95).filter(p95 => p95 !== null && p95 !== undefined);
  return { p95_ms: timed.length > 0 ? Math.max(...timed) : null, timed_projects: timed.length };
}

// *project*'s deep merge-ahead chains over the window: the per-length
// histogram and the deep figures shared/src/shared/chain_telemetry.py
// summarised. Per project only: it joins no cross-project total.
function projectChains(data, project) {
  return projectServed(data, project, 'chains');
}

// The Deep chains readers format the served summary. The deep threshold, and
// every deep count and rate, are the shared summary's: no reader here applies
// a threshold of its own, so a chain length is never re-classified client-side.
function hasDeepVerifies(chains) {
  return chains.deep_verifies > 0;
}

function deepFailRateText(chains) {
  if (!hasDeepVerifies(chains) || !Number.isFinite(chains.deep_fail_rate)) return NO_DEEP_CHAINS;
  return Math.round(chains.deep_fail_rate * 100) + '%';
}

function itemsPerDeepVerifyText(chains) {
  const perVerify = chains.items_landed_per_deep_verify;
  if (!hasDeepVerifies(chains) || !Number.isFinite(perVerify)) return NO_DEEP_CHAINS;
  return perVerify.toFixed(2);
}

// The counts behind items landed per deep verify ('153/138'), or undefined for
// a window with no deep verify, whose reading names no ratio.
function itemsPerDeepVerifyHint(chains) {
  if (!hasDeepVerifies(chains)) return undefined;
  return `${chains.items_landed_via_chain}/${chains.deep_verifies}`;
}

// The single-verify pass rate: the bucket the server labelled chain length 1.
// It is the reference a deep chain's landings are read against. A window that
// holds no single verify has no such bucket: null, never an empty one.
function singleVerifyBucket(chains) {
  const single = chains.histogram.find(row => row.chain_items === 1);
  return single && single.total > 0 ? single : null;
}

function singleVerifyPassText(chains) {
  const single = singleVerifyBucket(chains);
  if (!single) return NO_SINGLE_VERIFIES;
  return (single.passed / single.total).toFixed(2);
}

// The counts behind the single-verify pass rate ('237/304'), or undefined for
// a window with no single verify, whose reading names no rate.
function singleVerifyPassHint(chains) {
  const single = singleVerifyBucket(chains);
  if (!single) return undefined;
  return `${single.passed}/${single.total}`;
}

// One bar row per served bucket, in the server's ascending order.
function chainLengthRows(chains) {
  return chains.histogram.map(row => ({
    label: `${row.chain_items} ${row.chain_items === 1 ? 'item' : 'items'} · ${row.passed} of ${row.total} passed`,
    passed: row.passed,
    failed: row.total - row.passed,
    total: row.total,
  }));
}

// The card's caption states the counting rule behind items landed per deep
// verify: landed_via_chain is stamped on a chain's head and on each of its
// links, and the denominator is every deep verify, the failed ones included.
function deepChainsCaption(chains) {
  if (!hasDeepVerifies(chains)) return NO_DEEP_CHAINS_CAPTION;
  return 'items landed count heads and links · over every deep verify, failed ones included';
}

// The latency centiles are computed over attempts with a recorded duration
// only; this says over how many, and how many the outcomes total holds beside
// them. A block without the split states nothing rather than inventing a zero.
function latencyCaption(latency) {
  const l = latency || {};
  if (!Number.isFinite(l.with_duration) || !Number.isFinite(l.without_duration)) return '';
  return 'of ' + l.with_duration + ' with recorded duration · ' + l.without_duration + ' without';
}

// A span of whole minutes in its largest whole unit ('1-day', '6-h',
// '15-min'), or null for a value that is no positive whole number of minutes.
function spanText(minutes) {
  if (!Number.isInteger(minutes) || minutes <= 0) return null;
  if (minutes % 1440 === 0) return `${minutes / 1440}-day`;
  if (minutes % 60 === 0) return `${minutes / 60}-h`;
  return `${minutes}-min`;
}

// The trailing window the server counted each landing-rate point over
// (data/merge_queue.py::TRAILING_WINDOW_LADDER); a rate naming none states none.
function landingRateCaption(series) {
  const span = spanText((series || {}).trailing_minutes);
  return span === null ? QUEUE_EM_DASH : `landings/day · ${span} trailing`;
}

// A rate below 1 keeps two significant figures, so a window that landed
// something never reads 0/day; any other rate shows at most one decimal.
function rateText(perDay) {
  if (perDay !== 0 && Math.abs(perDay) < 1) return String(Number(perDay.toPrecision(2)));
  return String(Math.round(perDay * 10) / 10);
}

// The newest point, and the window mean the server counted over the whole window
// (data/merge_queue.py::trailing_landing_rates). An average of the points would lag
// the trailing window and miss the leading zeros the server trims.
function landingRateReading(series) {
  const values = series.values;
  if (values.length === 0) return '0/day · no landings in this window';
  const mean = series.window_mean_per_day;
  const meanText = Number.isFinite(mean) ? `${rateText(mean)}/day` : QUEUE_EM_DASH;
  return `now ${rateText(values[values.length - 1])}/day · mean ${meanText}`;
}

// ── verifying_now: the live "Verifying now" reading ────────────────────────

// *project*'s live reading: the verifies in flight and the chains they build.
function projectVerifyingNow(data, project) {
  return projectServed(data, project, 'verifying_now');
}

// The panel head's reading of a known value: how many verifies are in flight,
// and how many reserved chains have no verify. A held chain alone is not idle.
function verifyingNowReading(value) {
  const verifying = value.verifies.length;
  const held = value.held_without_verify.length;
  if (verifying === 0 && held === 0) return 'nothing verifying';
  const counted = `${verifying} verifying`;
  return held === 0 ? counted : `${counted} · ${held} held without a verify`;
}

// The words for each link flag the server serves (merge_chains.py::LinkFlag),
// held once. A live link needs none.
const LINK_FLAG_TEXT = Object.freeze({
  live: '',
  no_live_request: '⚠ no live request (cancelled while chained)',
  landing: 'landing',
});

// The flag's limit (PRD plans/merge-chain-visibility-prd.md D18), as its title.
const LINK_FLAG_LIMIT =
  'read from one get_merge_queue reply and keyed by task id: a duplicate live ' +
  'request for this task would hide this flag';

// One chain link as shown: its task, its flag's words and the limit behind
// them. A flag this table does not know renders verbatim, never blank.
function linkView(link) {
  const known = Object.prototype.hasOwnProperty.call(LINK_FLAG_TEXT, link.flag);
  const text = known ? LINK_FLAG_TEXT[link.flag] : String(link.flag);
  return { taskId: link.task_id, text, title: text && known ? LINK_FLAG_LIMIT : null };
}

// A span of seconds in MergeTab's age style ('42s', '5m', '1.9h'). The style's
// one home: tabs.jsx::fmtAgeSecs delegates here for Currently queued's ages.
function durationText(secs) {
  if (secs < 60) return `${Math.round(secs)}s`;
  const minutes = secs / 60;
  if (minutes < 60) return `${minutes.toFixed(0)}m`;
  return `${(minutes / 60).toFixed(1)}h`;
}

// How long a verify had run when the reading was taken: against the reading's
// own as_of, not the browser clock, so it is a fact of the same measurement.
function verifyAgeText(startedAt, asOf) {
  const started = Date.parse(startedAt);
  const measured = Date.parse(asOf);
  if (!Number.isFinite(started) || !Number.isFinite(measured) || started > measured) return QUEUE_EM_DASH;
  return durationText((measured - started) / 1000);
}

// 'building' until the chain's tip exists, then the tip and the hold left.
function chainText(chain) {
  if (!chain) return '';
  if (chain.tip === null || chain.tip === undefined) return 'building';
  const tip = `tip ${chain.tip.slice(0, 7)}`;
  if (!Number.isFinite(chain.seconds_left)) return tip;
  return `${tip} · hold ${durationText(chain.seconds_left)} left`;
}

function linkViews(chain) {
  return chain ? chain.links.map(linkView) : [];
}

// A hole has no value to draw: a panel renders the head's reason, never a stale
// row. datum.js::datumView decides what a hole is, so no reader here re-derives
// it; the Verifying now and Recent verifies row builders all ask this.
function knownQueueValue(datum) {
  return viewOfQueueDatum(datum).isHole ? null : datum.value;
}

// One display row per verify in flight, in served order.
function verifyRows(datum) {
  const value = knownQueueValue(datum);
  if (!value) return [];
  return value.verifies.map(row => ({
    taskId: row.task_id,
    kind: row.kind,
    hostText: row.host === null || row.host === undefined ? 'host —, dispatching' : row.host,
    ageText: verifyAgeText(row.started_at, datum.as_of),
    deadlineAt: row.deadline_at,
    baseText: row.base_main_sha ? row.base_main_sha.slice(0, 7) : QUEUE_EM_DASH,
    chainText: chainText(row.chain),
    links: linkViews(row.chain),
  }));
}

// One display row per reserved chain no verify row carries.
function heldRows(datum) {
  const value = knownQueueValue(datum);
  if (!value) return [];
  return value.held_without_verify.map(chain => ({
    ownerTaskId: chain.owner_task_id,
    chainText: chainText(chain),
    links: linkViews(chain),
  }));
}

// "Currently queued"'s mark for a task a verify names (D21: verifies_in_flight
// is the one owner of "is X verifying"), keyed by task id under α.
function inFlightText(value, taskId) {
  const id = String(taskId);
  return value.verifies.some(row => String(row.task_id) === id) ? 'in flight ↑' : '';
}

// ── verifies: the Recent verifies list ──────────────────────────────────────

// *project*'s newest merge verifies, cancelled verifies and voided verdicts
// over the window, each list with its window total
// (dashboard/src/dashboard/data/merge_verifies.py::verifies_wire).
function projectVerifies(data, project) {
  return projectServed(data, project, 'verifies');
}

// The panel head's reading: each list's window total.
function verifiesReading(value) {
  return `${value.total} verifies · ${value.cancelled.total} cancelled · ${value.voided.total} voided`;
}

function shownOverTotal(list) {
  return { shown: list.rows.length, total: list.total };
}

// Each list's rows shown over its window total, for its caption; null for a hole.
function verifyTableTotals(datum) {
  const value = knownQueueValue(datum);
  if (!value) return null;
  return {
    verifies: shownOverTotal(value),
    cancelled: shownOverTotal(value.cancelled),
    voided: shownOverTotal(value.voided),
  };
}

// The words for a deep row whose members the server could not name
// (merge_verifies.py::MembersReading), held once. A recorded reading names the
// members themselves; a reading this table does not know renders verbatim.
const MEMBERS_READING_TEXT = Object.freeze({
  before_9908: 'members unknown (before 9908)',
  not_recorded: 'members not recorded',
});

function orDash(value) {
  return value === null || value === undefined ? QUEUE_EM_DASH : String(value);
}

function msText(ms) {
  return Number.isFinite(ms) ? durationText(ms / 1000) : QUEUE_EM_DASH;
}

// A single verify names no chain; a deep one its members in served order, the
// head first, never sorted.
function membersText(row) {
  if (!row.deep) return '';
  if (row.members_reading === 'recorded') return (row.members || []).join(' · ');
  const known = Object.prototype.hasOwnProperty.call(MEMBERS_READING_TEXT, row.members_reading);
  return known ? MEMBERS_READING_TEXT[row.members_reading] : String(row.members_reading);
}

const VERIFY_OUTCOME = Object.freeze({
  true: { text: 'passed', tone: 'ok' },
  false: { text: 'failed', tone: 'bad' },
});

function verifyOutcome(passed) {
  return typeof passed === 'boolean' ? VERIFY_OUTCOME[passed] : { text: QUEUE_EM_DASH, tone: 'info' };
}

// One display row per served merge verify, newest first as served.
function recentVerifyRows(datum) {
  const value = knownQueueValue(datum);
  if (!value) return [];
  return value.rows.map(row => {
    const outcome = verifyOutcome(row.passed);
    return {
      taskId: row.task_id,
      at: row.timestamp,
      runnerText: orDash(row.runner),
      outcomeText: outcome.text,
      outcomeTone: outcome.tone,
      durationText: msText(row.duration_ms),
      reasonText: orDash(row.runner_reason),
      baseText: orDash(row.base_relation),
      itemsText: orDash(row.chain_items),
      membersText: membersText(row),
      chainIdText: orDash(row.chain_id),
    };
  });
}

// One display row per served cancel; the fraction is of the host's median verify.
function cancelledVerifyRows(datum) {
  const value = knownQueueValue(datum);
  if (!value) return [];
  return value.cancelled.rows.map(row => ({
    taskId: row.task_id,
    at: row.timestamp,
    causeText: orDash(row.cause),
    elapsedText: msText(row.elapsed_ms),
    fractionText: Number.isFinite(row.fraction) ? `${Math.round(row.fraction * 100)}% of median` : QUEUE_EM_DASH,
    hostText: orDash(row.host),
  }));
}

// One display row per served voided verdict.
function voidedVerdictRows(datum) {
  const value = knownQueueValue(datum);
  if (!value) return [];
  return value.voided.rows.map(row => ({
    taskId: row.task_id,
    at: row.timestamp,
    itemCommitText: row.item_commit ? row.item_commit.slice(0, 7) : QUEUE_EM_DASH,
    killerSiteText: orDash(row.killer_site),
    verifyElapsedText: msText(row.verify_elapsed_ms),
    chainIdText: orDash(row.chain_id),
  }));
}

// Module-unique export const, never a bare `API` — the CANONICAL note in
// datum.js's header, enforced at runtime by classic_script_scope.test.mjs.
const MERGE_QUEUE_API = {
  projectInQueue,
  inQueueOver,
  inQueueHistory,
  queuedSince,
  recentTotal,
  latencyCaption,
  projectDepth,
  projectLandingRate,
  landingRateCaption,
  landingRateReading,
  projectAttempts,
  attemptCount,
  attemptsOver,
  attemptsHistory,
  worstP95Over,
  totalHint,
  projectChains,
  deepFailRateText,
  itemsPerDeepVerifyText,
  itemsPerDeepVerifyHint,
  singleVerifyPassText,
  singleVerifyPassHint,
  chainLengthRows,
  deepChainsCaption,
  projectVerifyingNow,
  verifyingNowReading,
  verifyRows,
  heldRows,
  linkView,
  inFlightText,
  durationText,
  projectVerifies,
  verifiesReading,
  verifyTableTotals,
  recentVerifyRows,
  cancelledVerifyRows,
  voidedVerdictRows,
};

if (typeof module !== 'undefined' && module.exports) {
  module.exports = MERGE_QUEUE_API;
}
if (typeof window !== 'undefined') {
  window.DF_MERGE_QUEUE = MERGE_QUEUE_API;
}
