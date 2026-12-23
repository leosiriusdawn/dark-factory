// Prints the memory-eval client's vocabulary as one JSON object, for the
// producer's verdicts and parity states:
// `node _memory_evals_client_probe.mjs '{"verdicts": [...], "parities": [...]}'`.
// dashboard/tests/test_memory_evals_client_contract.py passes the producer's
// own vocabulary (memory_evals.py::_KNOWN_VERDICTS, ::PARITY_STATES) and
// compares what this prints against it and against
// redux_api.py::shape_memory_evals().
//
// It loads every classic script index.html loads, in order, into one window
// shim (_boundary_client.mjs::loadClient, where data.js stays inert), and reads
// only public globals: window.DF_DATA's pre-fetch MEMORY_EVALS seed, and
// window.DF_MEMORY_EVALS_FMT's badge tables and verdictBadge. It prints
//   seed            DF_DATA.MEMORY_EVALS;
//   verdict_table   Object.keys(VERDICT_BASES);
//   refined         Object.keys(PARITY_REFINEMENT);
//   plain           PARITY_PLAIN;
//   verdict_badges  {verdict: verdictBadge({verdict, parity: null})};
//   parity_badges   {parity: verdictBadge({verdict: null, parity})}.
//
// Exits 2, with a usage line on stderr, when its argument is missing or is not
// {verdicts, parities}, each a list of strings.
//
// A helper module, not a test: the `*.test.mjs` glob skips it.
import { loadClient } from './_boundary_client.mjs';

const USAGE = 'usage: node _memory_evals_client_probe.mjs \'{"verdicts": [<string>...], "parities": [<string>...]}\'';

function vocabularyFrom(arg) {
  if (arg === undefined) return null;
  let parsed;
  try {
    parsed = JSON.parse(arg);
  } catch {
    return null;
  }
  const strings = list => Array.isArray(list) && list.every(item => typeof item === 'string');
  if (parsed === null || typeof parsed !== 'object' || !strings(parsed.verdicts) || !strings(parsed.parities)) return null;
  return parsed;
}

const vocabulary = vocabularyFrom(process.argv[2]);
if (vocabulary === null) {
  process.stderr.write(`${USAGE}\n`);
  process.exit(2);
}

const { window } = loadClient();
const { VERDICT_BASES, PARITY_REFINEMENT, PARITY_PLAIN, verdictBadge } = window.DF_MEMORY_EVALS_FMT;
const badges = (values, entry) => Object.fromEntries(values.map(value => [value, verdictBadge(entry(value))]));

process.stdout.write(`${JSON.stringify({
  seed: window.DF_DATA.MEMORY_EVALS,
  verdict_table: Object.keys(VERDICT_BASES),
  refined: Object.keys(PARITY_REFINEMENT),
  plain: PARITY_PLAIN,
  verdict_badges: badges(vocabulary.verdicts, verdict => ({ verdict, parity: null })),
  parity_badges: badges(vocabulary.parities, parity => ({ verdict: null, parity })),
})}\n`);
