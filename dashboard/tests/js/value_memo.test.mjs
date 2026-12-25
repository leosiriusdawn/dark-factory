// Module-contract tests for value_memo.js: a render derivation memoised on the
// CONTENT of its inputs. contentKey is checked directly; useValueMemo is driven
// across renders through _react_stand_in.mjs, since the .jsx that call it are
// mounted elsewhere (render_escalation_analytics.test.mjs,
// render_burndown_charts.test.mjs).
//
// Run via `node --test` (dashboard/tests/test_graph_layout_js.py's
// `**/*.test.mjs` glob auto-discovers this file).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { reactStandIn } from './_react_stand_in.mjs';

const SPECIFIER = '../../src/dashboard/static/redux/value_memo.js';

// Requires the module fresh against `win` as the browser global.
function loadValueMemo(win = {}) {
  globalThis.window = win;
  const require = createRequire(import.meta.url);
  delete require.cache[require.resolve(SPECIFIER)];
  return { api: require(SPECIFIER), window: win };
}

const { api: valueMemoApi, window: loadedWindow } = loadValueMemo();
const { contentKey, createValueMemo } = valueMemoApi;

const NESTED = {
  rows: [{ date: '2026-12-01', n: 3, tags: ['a', 'b'] }, { date: '2026-12-02', n: 0, tags: [] }],
  meta: { label: 'x', depth: { more: [1, 2, [3]] } },
};
const clone = value => JSON.parse(JSON.stringify(value));

test('contentKey: structurally equal but separately allocated args give equal keys', () => {
  const rebuilt = {
    rows: [{ date: '2026-12-01', n: 3, tags: ['a', 'b'] }, { date: '2026-12-02', n: 0, tags: [] }],
    meta: { label: 'x', depth: { more: [1, 2, [3]] } },
  };
  assert.equal(contentKey([NESTED, 7, 'w']), contentKey([rebuilt, 7, 'w']));
  assert.equal(contentKey([NESTED, 7, 'w']), contentKey([clone(NESTED), 7, 'w']));
});

test('contentKey: any content change gives a different key', () => {
  const base = contentKey([NESTED, 7]);
  const changedNested = clone(NESTED);
  changedNested.meta.depth.more[2][0] = 4;
  assert.notEqual(contentKey([changedNested, 7]), base);
  const grown = clone(NESTED);
  grown.rows.push({ date: '2026-12-03', n: 1, tags: [] });
  assert.notEqual(contentKey([grown, 7]), base);
  assert.notEqual(contentKey([7, NESTED]), base, 'swapped top-level args');
});

test('contentKey: undefined, NaN and Infinity are never conflated with null', () => {
  const cases = [
    ['top-level arg', v => [v]],
    ['object property value', v => [{ k: v }]],
    ['array element', v => [[1, v]]],
  ];
  for (const [where, wrap] of cases) {
    const nullKey = contentKey(wrap(null));
    for (const [name, value] of [['undefined', undefined], ['NaN', NaN], ['Infinity', Infinity], ['-Infinity', -Infinity]]) {
      assert.notEqual(contentKey(wrap(value)), nullKey, `${name} vs null as ${where}`);
    }
    assert.notEqual(contentKey(wrap(NaN)), contentKey(wrap(undefined)), `NaN vs undefined as ${where}`);
    assert.notEqual(contentKey(wrap(Infinity)), contentKey(wrap(-Infinity)), `Infinity vs -Infinity as ${where}`);
  }
});

test('contentKey: refuses a function, Map, Set or symbol anywhere, naming the key and type', () => {
  const values = [
    ['function', () => 1],
    ['Map', new Map([[1, 2]])],
    ['Set', new Set([1])],
    ['symbol', Symbol('s')],
  ];
  for (const [typeName, value] of values) {
    assert.throws(
      () => contentKey([1, value]),
      err => err instanceof TypeError && err.message.includes(typeName) && /content key/i.test(err.message),
      `${typeName} as a top-level arg`,
    );
    assert.throws(
      () => contentKey([{ outer: { formatY: value } }]),
      err => err instanceof TypeError
        && err.message.includes('formatY')
        && err.message.includes(typeName)
        && /content key/i.test(err.message),
      `${typeName} nested under a named key`,
    );
  }
});

// A module-level derive that counts its calls and records its arguments.
function countingDerive() {
  const calls = [];
  const derive = (...args) => {
    calls.push(args);
    return { total: args.length, first: args[0] };
  };
  return { derive, calls };
}

function memoHarness() {
  const react = reactStandIn();
  const { useValueMemo } = createValueMemo(react);
  return { react, useValueMemo };
}

test('useValueMemo: the same argument references derive once and return the identical value', () => {
  const { react, useValueMemo } = memoHarness();
  const { derive, calls } = countingDerive();
  const results = [1, 2, 3].map(() => react.render(() => useValueMemo(derive, NESTED, 5)));
  assert.equal(calls.length, 1);
  assert.equal(results[1], results[0]);
  assert.equal(results[2], results[0]);
});

test('useValueMemo: fresh content-equal arguments do not derive again', () => {
  const { react, useValueMemo } = memoHarness();
  const { derive, calls } = countingDerive();
  const first = react.render(() => useValueMemo(derive, NESTED, 5));
  const second = react.render(() => useValueMemo(derive, clone(NESTED), 5));
  assert.equal(calls.length, 1);
  assert.equal(second, first);
});

test('useValueMemo: changed content derives with the new arguments', () => {
  const { react, useValueMemo } = memoHarness();
  const { derive, calls } = countingDerive();
  const first = react.render(() => useValueMemo(derive, NESTED, 5));
  const changed = clone(NESTED);
  changed.rows[0].n = 4;
  const second = react.render(() => useValueMemo(derive, changed, 5));
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[1], [changed, 5]);
  assert.notEqual(second, first);
  assert.equal(second.first, changed);
});

test('useValueMemo: the same argument references build no new content key; a new reference builds exactly one', () => {
  // A hover or toggle re-renders with the same references, and must not
  // re-serialise a large payload; a poll's new references must serialise once.
  const serialised = { count: 0 };
  const payload = () => ({
    rows: clone(NESTED.rows),
    toJSON() {
      serialised.count += 1;
      return { rows: this.rows };
    },
  });
  const { react, useValueMemo } = memoHarness();
  const { derive, calls } = countingDerive();
  const held = payload();
  const first = react.render(() => useValueMemo(derive, held, 5));
  assert.equal(serialised.count, 1, 'the first render builds the key once');
  for (let i = 0; i < 2; i += 1) react.render(() => useValueMemo(derive, held, 5));
  assert.equal(serialised.count, 1, 'renders over the same references serialised again');

  const second = react.render(() => useValueMemo(derive, payload(), 5));
  assert.equal(serialised.count, 2, 'a content-equal new reference serialises exactly once');
  assert.equal(calls.length, 1, 'and its equal key derives nothing');
  assert.equal(second, first);
});

test('useValueMemo: a different derive with content-equal arguments derives (derive is part of the key)', () => {
  const { react, useValueMemo } = memoHarness();
  let inlineCalls = 0;
  const values = [1, 2, 3].map(i => react.render(() => useValueMemo(() => {
    inlineCalls += 1;
    return i;
  }, NESTED)));
  assert.equal(inlineCalls, 3, 'an inline closure recomputes every render');
  assert.deepEqual(values, [1, 2, 3], 'never a stale value');
});

test('load: assigns window.DF_VALUE_MEMO and module.exports the same object, reading no window global', () => {
  const win = {};
  const reads = [];
  const recording = new Proxy(win, {
    get(target, key, receiver) {
      reads.push(String(key));
      return Reflect.get(target, key, receiver);
    },
  });
  const { api } = loadValueMemo(recording);
  assert.deepEqual(reads, [], 'no window property is read at load');
  assert.equal(win.DF_VALUE_MEMO, api);
  assert.deepEqual(Object.keys(win), ['DF_VALUE_MEMO']);
  assert.equal(typeof api.contentKey, 'function');
  assert.equal(typeof api.createValueMemo, 'function');
  assert.equal(loadedWindow.DF_VALUE_MEMO, valueMemoApi);
});
