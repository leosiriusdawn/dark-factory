// Boundary family 4a, the escalation corpus: sketch #10.
//
// The REAL /escalations and /escalation-analytics routes served each body
// over one live queue, in two corpus-TTL generations (test_boundary_js.py
// builds them). Each pair lands through data.js's real refreshOne and is read
// the way the Escalations pill and the analytics strip read it.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { applyServed, loadClient, payload } from './_boundary_client.mjs';

const ESCALATIONS = '/api/v2/dashboard/escalations';
const ANALYTICS = '/api/v2/dashboard/escalation-analytics';

for (const generation of ['a', 'b']) {
  test(`sketch #10: in TTL generation ${generation} the pill reads 2 and the strip 5, as of one walk`, async () => {
    const client = loadClient();
    let receivedAt;
    for (const [path, name] of [[ESCALATIONS, `escalations_${generation}`], [ANALYTICS, `analytics_${generation}`]]) {
      const body = payload(name);
      receivedAt = Date.parse(body.served_at);
      assert.equal(await applyServed(client, path, body, { receivedAt }), 'applied', name);
    }
    const D = client.window.DF_DATA;
    const { queuePending, openInHistoryOver } = client.window.DF_ESCALATION_VIEWS;
    const read = datum => client.window.DF_DATUM.datumView(datum, { now: receivedAt });

    const pill = queuePending(D);
    const strip = openInHistoryOver(D, null);
    assert.deepEqual([read(pill).text, read(strip).text], ['2', '5']);
    assert.deepEqual([pill.state, strip.state], ['fresh', 'fresh']);
    assert.equal(pill.as_of, strip.as_of, 'the pill and the strip must count one walk');
  });
}

test('the served compact ESCALATIONS lands in DF_DATA as full rows', async () => {
  const client = loadClient();
  const body = payload('escalations_a');
  const served = structuredClone(body.ESCALATIONS);
  const populated = served.subsections.filter(sub => sub.escalations.length > 0);
  assert.ok(populated.length > 0, 'the served body lists no escalation');
  for (const sub of populated) {
    assert.ok(sub.row_defaults, `${sub.id} is served without row_defaults, so this pin would pass undecoded`);
    assert.ok(sub.escalations.every(row => !('task' in row)), `${sub.id} is served with whole task Datums`);
  }

  assert.equal(await applyServed(client, ESCALATIONS, body), 'applied');

  const landed = client.window.DF_DATA.ESCALATIONS;
  const rows = landed.subsections.flatMap(sub => sub.escalations);
  assert.equal(rows.length, populated.flatMap(sub => sub.escalations).length);
  for (const row of rows) {
    assert.equal(typeof row.status, 'string', row.id);
    assert.deepEqual(
      Object.keys(row.task).sort(), ['as_of', 'freshness_bound_seconds', 'reason', 'state', 'value'], row.id,
    );
  }
  assert.deepEqual(landed, client.window.DF_ESCALATIONS_WIRE.expandEscalations(served));
});
