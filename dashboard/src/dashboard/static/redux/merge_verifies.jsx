/* merge_verifies.jsx — the per-project "Recent verifies" panel on the Merge
   Queue tab: the newest merge_verify rows over the window (runner, outcome,
   runner_reason, base_relation, chain items and members), then the newest
   cancelled verifies and voided verdicts, each list captioned with its window
   total.

   Render behaviour is covered by
   dashboard/tests/js/jsx_render_merge_verifies.test.mjs; the panel's placement
   inside MergeTab by jsx_render_merge.test.mjs.

   LOAD ORDER IS THE CONTRACT, in both directions.

   UPSTREAM — datum.js, window_chip.js, merge_queue.js and shell.jsx must load
   BEFORE this file, because the destructures of window.DF_SHELL,
   window.DF_MERGE_QUEUE and window.DF_WINDOW_CHIP below run at module top
   level with no fallback. A later tag leaves a global undefined here, which
   throws, which leaves window.DF_MERGE_VERIFIES undefined for tabs.jsx — the
   downstream contract below, one link back.

   DOWNSTREAM — this file must load BEFORE tabs.jsx, which destructures
   window.DF_MERGE_VERIFIES at module top level (the merge_chains.jsx
   precedent), so a later tag would blank every tab defined there.
   test_index_html.py::_MODULE_EDGES pins both directions.

   The payload is MERGE_QUEUE[project].verifies, projected by
   dashboard/src/dashboard/data/merge_verifies.py::verifies_wire and served by
   dashboard/src/dashboard/data/redux_api.py::shape_merge_queue. This file
   reads it only through merge_queue.js, the ONE reader of the /merge-queue
   Datums: the row builders there return no rows, and verifyTableTotals null,
   for an unknown reading, so nothing here branches on the Datum's state.

   Exports: window.DF_MERGE_VERIFIES = { RecentVerifiesPanel }
*/
// MV-prefixed per the SCOPE note in
// dashboard/tests/js/classic_script_scope.test.mjs: a readability convention,
// not a collision workaround.
const { DatumReading: MVDatumReading, fmtDateTime: mvFmtDateTime } = window.DF_SHELL;
const {
  verifiesReading: mvVerifiesReading,
  verifyTableTotals: mvVerifyTableTotals,
  recentVerifyRows: mvRecentVerifyRows,
  cancelledVerifyRows: mvCancelledVerifyRows,
  voidedVerdictRows: mvVoidedVerdictRows,
} = window.DF_MERGE_QUEUE;
const { recentMergesCaption: mvRecentMergesCaption } = window.DF_WINDOW_CHIP;

// One titled, captioned list under the verify table; `columns` heads its cells.
function MVSubTable({ title, caption, columns, children }) {
  return (
    <div data-testid="verify-subtable" style={{ marginTop: 12 }}>
      <div className="panel-head">
        <span className="subtable-title" style={{ fontSize: 12, color: 'var(--fg-2)' }}>{title}</span>
        <span className="subtable-caption" style={{ fontSize: 11, color: 'var(--fg-3)' }}>{caption}</span>
      </div>
      <table className="tbl">
        <thead><tr>{columns.map(([label, num]) => <th key={label} className={num ? 'num' : undefined}>{label}</th>)}</tr></thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

const MV_CANCEL_COLUMNS = [['Task'], ['Cause'], ['Host'], ['Elapsed', true], ['Of median', true], ['When', true]];
const MV_VOID_COLUMNS = [['Task'], ['Item commit'], ['Killer site'], ['Verify elapsed', true], ['Chain'], ['When', true]];

// The panel. `verifies` is the served MERGE_QUEUE[project].verifies Datum as
// merge_queue.js::projectVerifies stamps it; `echo` the /merge-queue window
// echo every caption names.
function RecentVerifiesPanel({ verifies, echo }) {
  const totals = mvVerifyTableTotals(verifies);
  const rows = mvRecentVerifyRows(verifies);
  const caption = list => mvRecentMergesCaption(list.shown, list.total, echo);
  return (
    <div className="col-span-12 panel">
      <div className="panel-head">
        <span className="title">Recent verifies</span>
        <span className="meta">
          <MVDatumReading datum={verifies} format={mvVerifiesReading} />
          {totals && <span data-testid="verify-caption" style={{ marginLeft: 8 }}>{caption(totals.verifies)}</span>}
        </span>
      </div>
      <div className="panel-body flush">
        <table className="tbl">
          <thead><tr><th>Task</th><th>Outcome</th><th>Runner</th><th>Reason</th><th>Base</th><th className="num">Items</th><th>Members</th><th>Chain</th><th className="num">Duration</th><th className="num">When</th></tr></thead>
          <tbody>
            {rows.map((row, i) => (
              <tr key={i} data-testid="recent-verify-row">
                <td className="mono">{row.taskId}</td>
                <td><span className={`badge ${row.outcomeTone}`}>{row.outcomeText}</span></td>
                <td className="mono" style={{ fontSize: 11 }}>{row.runnerText}</td>
                <td className="mono" style={{ fontSize: 11 }}>{row.reasonText}</td>
                <td className="mono" style={{ fontSize: 11 }}>{row.baseText}</td>
                <td className="num">{row.itemsText}</td>
                <td className="mono" style={{ fontSize: 11, color: 'var(--fg-3)' }}>{row.membersText}</td>
                <td className="mono" style={{ fontSize: 11, color: 'var(--fg-3)' }}>{row.chainIdText}</td>
                <td className="num">{row.durationText}</td>
                <td className="num" style={{ color: 'var(--fg-3)' }}>{mvFmtDateTime(row.at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {totals && totals.cancelled.total > 0 && (
          <MVSubTable title="Cancelled verifies" caption={caption(totals.cancelled)} columns={MV_CANCEL_COLUMNS}>
            {mvCancelledVerifyRows(verifies).map((row, i) => (
              <tr key={i} data-testid="cancelled-verify-row">
                <td className="mono">{row.taskId}</td>
                <td>{row.causeText}</td>
                <td className="mono" style={{ fontSize: 11 }}>{row.hostText}</td>
                <td className="num">{row.elapsedText}</td>
                <td className="num">{row.fractionText}</td>
                <td className="num" style={{ color: 'var(--fg-3)' }}>{mvFmtDateTime(row.at)}</td>
              </tr>
            ))}
          </MVSubTable>
        )}
        {totals && totals.voided.total > 0 && (
          <MVSubTable title="Voided verdicts" caption={caption(totals.voided)} columns={MV_VOID_COLUMNS}>
            {mvVoidedVerdictRows(verifies).map((row, i) => (
              <tr key={i} data-testid="voided-verdict-row">
                <td className="mono">{row.taskId}</td>
                <td className="mono">{row.itemCommitText}</td>
                <td>{row.killerSiteText}</td>
                <td className="num">{row.verifyElapsedText}</td>
                <td className="mono" style={{ fontSize: 11, color: 'var(--fg-3)' }}>{row.chainIdText}</td>
                <td className="num" style={{ color: 'var(--fg-3)' }}>{mvFmtDateTime(row.at)}</td>
              </tr>
            ))}
          </MVSubTable>
        )}
      </div>
    </div>
  );
}

window.DF_MERGE_VERIFIES = { RecentVerifiesPanel };
