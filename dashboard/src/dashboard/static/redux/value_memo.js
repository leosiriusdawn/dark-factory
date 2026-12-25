// value_memo.js — memoise a render derivation on the CONTENT of its inputs.
// useValueMemo(derive, ...args) returns derive(...args), recomputed only when
// derive or the content of args changes. data.js::applyKey hands every key a
// freshly parsed value on each poll, so a memo keyed on references would miss
// on every poll; a content key hits whenever the poll carried the same data.
//
// THE CONTRACT, whose single home is this header (consumers point here):
//   - derive is a module-scope function that reads nothing that can change
//     after load except its arguments. Constants, components and DF_* helper
//     modules bound at load (or read off window at call time, since they never
//     change) are fine. window.DF_DATA, the clock (Date.now), storage, a user
//     preference and mutable module state are not: a memo hit would freeze
//     them, so pass what is needed as an argument or keep the reader outside
//     the memo. An inline closure is safe but useless: derive is part of the
//     key, so a new closure recomputes every render.
//   - every argument is JSON data. contentKey refuses a function, Map, Set or
//     symbol, which JSON would silently drop or flatten.
//   - a call site passes a fixed number of arguments (React's deps rule).
//   - the key may over-distinguish (undefined vs null, key order), which costs
//     a recompute, and never conflates two different inputs.
//
// Why not React.memo: tabs read window.DF_DATA, which data.js::applyKey
// mutates, so a props compare would skip a data arrival; a key over the
// derive's own inputs cannot.
//
// LOAD CONTRACT. It reads no window.DF_* global. index.html loads it before the
// Babel JSX tags, so window.DF_VALUE_MEMO exists before its consumers
// destructure it at module scope (test_index_html.py pins the order). node
// requires the same file as CommonJS; coverage is in
// dashboard/tests/js/value_memo.test.mjs.
//
// Every exported helper is a function declaration, not a const: a .jsx
// destructure of it compiles to a global `var`, which may share the classic
// scripts' scope with a `function` but not with a `const`.

// Tagged markers for the values JSON would write as null or drop. The prefix is
// a control character no dashboard payload string carries.
const VALUE_MEMO_TAG = '\u0000df-value-memo:';

function valueMemoTypeName(value) {
  if (typeof value === 'function') return 'function';
  if (typeof value === 'symbol') return 'symbol';
  if (value instanceof Map) return 'Map';
  if (value instanceof Set) return 'Set';
  return null;
}

// The JSON text of `args`, an array of a derive's arguments.
function contentKey(args) {
  return JSON.stringify(args, function valueMemoReplacer(key, value) {
    const refused = valueMemoTypeName(value);
    if (refused) {
      const where = key === '' ? 'the argument list' : `key '${key}'`;
      throw new TypeError(
        `DF_VALUE_MEMO: ${where} holds a ${refused}; a content key cannot see that value`,
      );
    }
    if (value === undefined) return `${VALUE_MEMO_TAG}undefined`;
    if (typeof value === 'number' && !Number.isFinite(value)) return `${VALUE_MEMO_TAG}${value}`;
    return value;
  });
}

// The content-keyed memo hook, built over `React` (or anything carrying its
// useMemo).
function createValueMemo(React) {
  function useValueMemo(derive, ...args) {
    // Same references (a hover or toggle render): no JSON work.
    const key = React.useMemo(() => contentKey(args), args); // eslint-disable-line react-hooks/exhaustive-deps
    // Same content from a new poll: the key is equal, so the value hits.
    return React.useMemo(() => derive(...args), [derive, key]); // eslint-disable-line react-hooks/exhaustive-deps
  }
  return { useValueMemo };
}

// Module-unique export const, never a bare `API` — the CANONICAL note in
// datum.js's header, enforced at runtime by classic_script_scope.test.mjs.
const VALUE_MEMO_API = { contentKey, createValueMemo };

if (typeof module !== 'undefined' && module.exports) {
  module.exports = VALUE_MEMO_API;
}
if (typeof window !== 'undefined') {
  window.DF_VALUE_MEMO = VALUE_MEMO_API;
}
