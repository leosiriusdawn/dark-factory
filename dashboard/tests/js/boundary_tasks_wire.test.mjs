// The compact /tasks wire, landed on the real client: every TASKS_SNAPSHOT
// entry the real route serves (dashboard/src/dashboard/data/tasks_wire.py::
// snapshot_entry) goes through data.js's real refreshOne, which expands it
// with tasks_wire.js before storing any of the response's keys. A regression
// pin for the registry wiring and the decode-before-store path, over the
// bodies test_boundary_js.py builds rather than hand-built ones.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { applyServed, loadClient, payload } from './_boundary_client.mjs';

const TASKS = '/api/v2/dashboard/tasks';

function servedRowsOf(snapshot) {
  return Object.values(snapshot).flatMap(entry => entry.rows.value || []);
}

for (const scenario of ['census_fresh', 'tasks_with_p']) {
  test(`the served ${scenario} /tasks body lands expanded, every row carrying its project and status`, async () => {
    const client = loadClient();
    const body = payload(scenario);
    const served = body.TASKS_SNAPSHOT;
    assert.ok(servedRowsOf(served).length > 0, `${scenario} serves no task rows to land`);
    assert.ok(
      Object.values(served).some(entry => 'row_defaults' in entry) && servedRowsOf(served).every(row => !('project' in row)),
      `${scenario} is not the compact wire, so nothing here exercises the decode`,
    );

    assert.equal(await applyServed(client, TASKS, body, { receivedAt: Date.parse(body.served_at) }), 'applied');

    const { DF_DATA: data, DF_TASKS_WIRE: tasksWire, DF_TASK_SNAPSHOT: snapshotReaders } = client.window;
    assert.deepEqual(data.TASKS_SNAPSHOT, tasksWire.expandTasksSnapshot(served));
    for (const entry of Object.values(data.TASKS_SNAPSHOT)) assert.ok(!('row_defaults' in entry), entry);
    assert.equal(data.TASKS_PROJECT_COUNT, body.TASKS_PROJECT_COUNT);

    const rows = snapshotReaders.snapshotRowsOver(data);
    assert.equal(rows.length, servedRowsOf(served).length);
    const projectOf = new Map(
      Object.entries(served).flatMap(([project, entry]) => (entry.rows.value || []).map(row => [row.id, project])),
    );
    for (const row of rows) {
      assert.equal(row.project, projectOf.get(row.id), row.id);
      assert.equal(typeof row.status, 'string', row.id);
    }
  });
}
