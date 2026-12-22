/* merge_chains.jsx — the per-project "Verifying now" panel on the Merge Queue
   tab: the merge verifies running now, each with the chain it builds, and any
   reserved chain whose owner has no verify (PRD
   plans/merge-chain-visibility-prd.md leaf α, §8.3).

   Render behaviour is covered by dashboard/tests/js/jsx_render_merge_chains.test.mjs;
   the panel's placement inside MergeTab by jsx_render_merge.test.mjs.

   LOAD ORDER IS THE CONTRACT, in both directions.

   UPSTREAM — datum.js, merge_queue.js and shell.jsx must load BEFORE this
   file, because the destructures of window.DF_MERGE_QUEUE and window.DF_SHELL
   below run at module top level with no fallback. A later tag leaves a global
   undefined here, which throws, which leaves window.DF_MERGE_CHAINS undefined
   for tabs.jsx — the downstream contract below, one link back.

   DOWNSTREAM — this file must load BEFORE tabs.jsx, which destructures
   window.DF_MERGE_CHAINS at module top level (the tab_memory_evals.jsx
   precedent), so a later tag would blank every tab defined there.
   test_index_html.py::_MODULE_EDGES pins both directions.

   The payload is MERGE_QUEUE[project].verifying_now, projected by
   dashboard/src/dashboard/data/merge_chains.py::project_verifying_now from the
   live get_merge_queue reply and served by
   dashboard/src/dashboard/data/redux_api.py::shape_merge_queue. This file
   reads it only through merge_queue.js, the ONE reader of the /merge-queue
   Datums: the row builders there return no rows for an unknown reading, so
   nothing here branches on the Datum's state.

   Exports: window.DF_MERGE_CHAINS = { VerifyingNowPanel }
*/
// MC-prefixed per the SCOPE note in
// dashboard/tests/js/classic_script_scope.test.mjs: a readability convention,
// not a collision workaround.
const { DatumReading: MCDatumReading, fmtDateTime: mcFmtDateTime } = window.DF_SHELL;
const {
  verifyingNowReading: mcVerifyingNowReading,
  verifyRows: mcVerifyRows,
  heldRows: mcHeldRows,
} = window.DF_MERGE_QUEUE;

// A chain's state, then its links in land order, each with its flag's words
// and the flag's limit as the title (merge_queue.js::linkView).
function MCChainCell({ chainText, links }) {
  return (
    <>
      <span className="chain-text mono">{chainText}</span>
      {links.map((link, i) => (
        <span key={i} data-testid="chain-link" title={link.title || undefined} style={{ marginLeft: 8 }}>
          <span className="link-task mono">{link.taskId}</span>
          <span className="link-flag" style={{ marginLeft: 4, color: 'var(--warn)' }}>{link.text}</span>
        </span>
      ))}
    </>
  );
}

// The panel. `verifying_now` is the served MERGE_QUEUE[project].verifying_now
// Datum as merge_queue.js::projectVerifyingNow stamps it, named after that
// wire field; MergeTab reads it once and hands the same Datum to Currently
// queued's "in flight ↑" column.
function VerifyingNowPanel({ verifying_now }) {
  const verifies = mcVerifyRows(verifying_now);
  const held = mcHeldRows(verifying_now);
  return (
    <div className="col-span-12 panel">
      <div className="panel-head">
        <span className="title">Verifying now</span>
        <span className="meta"><MCDatumReading datum={verifying_now} format={mcVerifyingNowReading} /></span>
      </div>
      <div className="panel-body flush">
        <table className="tbl">
          <thead><tr><th>Task</th><th>Kind</th><th>Host</th><th className="num">Age</th><th className="num">Deadline</th><th>Base</th><th>Chain</th></tr></thead>
          <tbody>
            {verifies.map((row, i) => (
              <tr key={`verify-${i}`} data-testid="verify-row">
                <td className="mono">{row.taskId}</td>
                <td>{row.kind}</td>
                <td className="mono" style={{ fontSize: 11 }}>{row.hostText}</td>
                <td className="num">{row.ageText}</td>
                <td className="num" style={{ color: 'var(--fg-3)' }}>{mcFmtDateTime(row.deadlineAt)}</td>
                <td className="mono" style={{ color: 'var(--fg-3)' }}>{row.baseText}</td>
                <td><MCChainCell chainText={row.chainText} links={row.links} /></td>
              </tr>
            ))}
            {held.map((row, i) => (
              <tr key={`held-${i}`} data-testid="held-row">
                <td className="mono">{row.ownerTaskId}</td>
                <td colSpan={5} style={{ color: 'var(--fg-3)' }}>held without a verify</td>
                <td><MCChainCell chainText={row.chainText} links={row.links} /></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

window.DF_MERGE_CHAINS = { VerifyingNowPanel };
