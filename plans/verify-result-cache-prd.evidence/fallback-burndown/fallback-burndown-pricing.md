# Burning down the widest-key fall-back: price of the curve and of one tool rule

Measurement seat, 2026-12-08, follow-up to `recursive-closure-pricing.md` (same folder). For the lead; not reviewed. Scripts and
results: `<scratch>/closure2/` (`bd_sites.py`, `bd_price.py`, `bd/`, `bd_results.json`).

## In short

- **Starting point (R-s1-runs, P3, seam-guard file out):** 72.3% of tests pooled are on the widest key, including every `orchestrator`
  and every `fused-memory` test. Under that, 46.8% to 67.6% of (merge verify, test) pairs keep their key. The one-step base starts
  at 52.0% on the widest key and 59.1% to 74.5% keep their key.
- **The curve is steep but stepped.** Removing the top 5 sites leaves 47.7% of tests on the widest key; the top 10 leave 16.6%; the
  top 20 leave 12.7%; removing all 151 leaves 0%. Keys then stay put at 58.3%–72.4% (top 5), 76.0%–79.6% (top 10), 77.6%–80.4% (top
  20) and 83.4% (all). Nothing moves until a whole cluster is gone: three `config.py` validators, two `PlanLifecycle` methods, and
  the `fused-memory` test helper, which each reach the same tests.
- **The `self`/`cls` tool rule alone clears almost nothing.** It covers 28 of the 151 sites and touches 60% of the tests on the
  widest key, but it clears only 1.1% of them: 72.3% → 71.5% pooled, 0 for `orchestrator` and `fused-memory`. Every test it touches
  also holds a site it does not cover, mostly the `config.py` validators (`getattr(self.models, role)` is not bare `self`).
- **Extended to constant names, it clears `fused-memory`.** The extension treats a name given by a module string constant, a loop
  variable over a literal tuple, or `__dict__['literal']` as a literal. Then 43.6% of tests pooled are on the widest key, `fused-memory`
  12.8%, and 63.5% to 74.6% of pairs keep their key. `orchestrator` still stays at 100%, held by `_validate_models_in_allowlist`.
- **The base needs the same burn-down.** For the base key: top 1 → 25.2% on the widest key, top 10 → 16.2%, all → 0%, with keys
  staying put 75.1%–81.1%, 79.8%–83.4% and 87.7%. The rule alone gives 50.1%; the rule with constant names gives 22.1%.
- **Correction to my earlier report.** For R, its P3 row (and the lead's "71.5%") left out sites in functions that ran at load in the
  files a test executes. The base's P3 row counted them. Counted the same way, R-s1-runs is 72.3%, not 48.4%, and its planning range
  under P3 is 46.8%–67.6%, not 61.1%–72.9%.

## Rules behind every figure

- **Population and price.** The same as before: 2,096 sampled tests of nine modules, with per-test line coverage at `77417b`, over the
  238 merge verifies of seven days. The price is the share of (merge verify, test) pairs whose key does not move, pooled by each
  module's real test count (`fn/tables.py::WEIGHTS`). It is a count of tests, not test time. A pass is assumed stored at the
  previous merge verify, and refusals and the schedule are ignored.
- **Keys.** *R-s1-runs*: the recursive closure, with the test file and conftests following only imports that can run for the test
  (`recursive-closure-pricing.md` §2). *Base*: the one-step rule with functions run at import keyed by source (A7.5's 87.7% row).
- **Widest key, import-surface grain.** A test on the widest key also moves whenever any file in its loaded set changes its import
  surface. Both stand-ins for that set are reused from `fallback/flags.npz`: *worker* (low end, everything the sample's shared
  worker imported) and *closure* (high end, the static import closure of the test's own files). Each "keep their key" figure below
  is given as worker to closure.
- **Site.** A function (`file::qualified name`) holding, outside nested functions, one of `fallback/fb.py::_reasons`' lookups:
  - `getattr`, `hasattr`, `setattr` or `delattr` called bare with a computed name;
  - `x.__dict__`;
  - `vars()`;
  - `globals()`, `locals()`, `eval` or `exec`;
  - a computed `import_module` or `__import__`.

  A file defining a module `__getattr__` also counts as a site. Sites in `orchestrator/tests/_spawn_seam_guard.py` are left out.
- **P3: when a site puts a test on the widest key.** Any of these counts:
  - the test executed the function (its own context or a visible wider fixture);
  - the function ran while the process loaded and is in a file the test executes, its test file or a conftest;
  - the function ran at load and R keys it by source because the closure reached its name;
  - the key enters a file defining a module `__getattr__`.

  Both keys get the same treatment.
- **Burn-down order.** Sites are ranked, per key, by the pooled share of sampled tests whose site set contains them. Ties are broken
  by first appearance. The top *k* are removed, and a test stays on the widest key while any of its sites remains.
- **Tool rule (the brief's).** A site is covered when every lookup it holds is `getattr`, `hasattr` or `setattr`, called bare, with a
  computed name and with first argument the bare name `self` or `cls`. A covered site no longer puts the test on the widest key.
  Instead the files of the enclosing class (nearest `ClassDef` ancestor) and of every base class the resolver can follow are keyed
  whole, by object id. The resolver follows first-party classes through imports and re-exports, recursively. The rule is priced
  before any site is removed.
- **Rule plus constant names (my addition).** This is the tool rule, plus a lookup whose name is in fact a constant counts as a literal
  lookup and keys nothing extra. A constant name is:
  - a module-level name bound once to a string literal (`_TRACK_SENTINEL = '_df_tracks...'`);
  - a loop variable over a literal tuple or list of string literals in the same function;
  - `x.__dict__['literal']`.

## 1. The burn-down curve

On the widest key / keep their key (worker to closure), in %.

**R-s1-runs** (151 sites)

| Sites removed | Pooled | `orchestrator` | `fused-memory` |
|---|---|---|---|
| none | 72.3 / 46.8–67.6 | 100 / 22.5–49.6 | 100 / 30.5–64.3 |
| top 1, 2 or 3 | 72.3 / 46.8–67.6 | 100 / 22.5–49.6 | 100 / 30.5–64.3 |
| top 5 | 47.7 / 58.3–72.4 | 31.9 / 54.4–62.9 | 100 / 30.5–64.3 |
| top 10 | 16.6 / 76.0–79.6 | 22.0 / 58.6–64.4 | 15.7 / 80.2–84.5 |
| top 20 | 12.7 / 77.6–80.4 | 14.5 / 61.6–65.4 | 14.3 / 81.0–85.0 |
| all | 0 / 83.4 | 0 / 67.7 | 0 / 89.0 |

**Base** (150 sites)

| Sites removed | Pooled | `orchestrator` | `fused-memory` |
|---|---|---|---|
| none | 52.0 / 59.1–74.5 | 45.4 / 55.4–67.7 | 100 / 30.5–64.3 |
| top 1, 2 or 3 | 25.2 / 75.1–81.1 | 45.4 / 55.4–67.7 | 15.9 / 80.6–85.1 |
| top 5 | 19.8 / 77.9–82.5 | 30.6 / 63.3–71.6 | 15.9 / 80.6–85.1 |
| top 10 | 16.2 / 79.8–83.4 | 21.1 / 68.3–74.0 | 15.9 / 80.6–85.1 |
| top 20 | 12.4 / 81.7–84.4 | 14.1 / 71.6–75.4 | 13.8 / 81.8–85.8 |
| all | 0 / 87.7 | 0 / 78.7 | 0 / 89.7 |

The flat steps are clusters that reach the same tests, so only removing the whole cluster helps:
- the three `config.py` validators (ranks 1 to 3 under R);
- the two `PlanLifecycle` methods (ranks 4 and 5);
- the `fused-memory` helper alone (rank 6 under R, rank 1 under the base).

Under R, `fused-memory` needs rank 6 (the helper) and rank 7 (`Mem0RetryPolicy`) before it moves.

**The top twenty sites under R-s1-runs.** "Tests" is sampled tests (of 2,096) and pooled share; "Rule" says whether the tool rule
(A) or the rule plus constant names (B) covers the site.

| # | Site | Lookup | Tests | Rule |
|---|---|---|---|---|
| 1 | `orchestrator/src/orchestrator/config.py::MergeDeepConfig._validate_depth_table` | `getattr(row, column)`, `column` from a literal pair | 328 (36.6%) | B |
| 2 | `orchestrator/src/orchestrator/config.py::OrchestratorConfig._validate_models_in_allowlist` | `getattr(self.backends, role)`, `getattr(self.models, role)` over `model_fields` | 328 (36.6%) | no |
| 3 | `orchestrator/src/orchestrator/config.py::OrchestratorConfig._honor_deprecated_simple_task_scalars` | `self.__dict__['simple_task_…']` (literal keys) | 328 (36.6%) | B |
| 4 | `orchestrator/src/orchestrator/artifacts.py::PlanLifecycle.markers_present` | `getattr(self, name)` over `_LIFECYCLE_KEYS` | 304 (36.1%) | A |
| 5 | `orchestrator/src/orchestrator/artifacts.py::PlanLifecycle.__post_init__` | `getattr(self, name)` over `_LIFECYCLE_KEYS` | 304 (36.1%) | A |
| 6 | `fused-memory/tests/_fm_httpx_leaks.py::track_async_httpx_clients` | `getattr`/`setattr` of a sentinel on a function, name a module constant | 421 (32.0%) | B |
| 7 | `fused-memory/src/fused_memory/services/mem0_write_retry.py::Mem0RetryPolicy.__post_init__` | `getattr(self, name)` | 76 (5.8%) | A |
| 8 | `orchestrator/src/orchestrator/merge_lane/__init__.py::<module __getattr__>` | lazy re-export table, `importlib` | 106 (5.1%) | no |
| 9 | `orchestrator/src/orchestrator/agents/token_pricing.py::TokenUsage.__post_init__` | `getattr(self, name)` | 31 (3.7%) | A |
| 10 | `orchestrator/tests/_orch_helpers.py::pydantic_spec` | `getattr(model, name)` over `inspect.getmembers` (builds a mock spec) | 21 (2.5%) | no |
| 11 | `orchestrator/src/orchestrator/routing.py::resolve_route` | `getattr`/`hasattr(config.budgets/max_turns/effort, key)`, per-role key | 14 (1.7%) | no |
| 12 | `orchestrator/src/orchestrator/routing.py::configured_model` | `getattr(models, _config_key(role))` | 14 (1.7%) | no |
| 13 | `orchestrator/src/orchestrator/artifacts.py::Plan.to_json` | `getattr(self.lifecycle, name)` over `_LIFECYCLE_KEYS` | 13 (1.5%) | no |
| 14 | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._invoke` | `getattr(timeouts_cfg, role_key)` | 10 (1.2%) | no |
| 15 | `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._backend_for` | `getattr(self.config.backends, role key)` | 10 (1.2%) | no |
| 16 | `shared/src/shared/psi.py::PsiSample._tripping_arms` | `getattr(cfg, arm.field)` | 10 (1.1%) | no |
| 17 | `orchestrator/src/orchestrator/scheduler.py::Scheduler.acquire_next` | `getattr(self, name)` | 9 (1.1%) | A |
| 18 | `tests/scripts/review_all_program_cli.py::load_program_module` | `import_module(<computed>)` | 14 (0.8%) | no |
| 19 | `orchestrator/src/orchestrator/agents/prompt_digest.py::_resolve` | `vars()` | 6 (0.7%) | no |
| 20 | `fused-memory/src/fused_memory/server/mem0_update_authz.py::_mem0_update_attr` | `getattr(obj, <computed>)` | 9 (0.7%) | no |

Ranks 1 to 5 and 7 reach most of their tests because R reached their names and keys the function, which ran at load, by source:
210 `orchestrator` tests for the validators and 265 for `PlanLifecycle`. Rank 6 is a function that ran at load in a helper the
`fused-memory` tests execute (420 of 421 tests). The base reaches ranks 1 to 5 in 118 and 39 tests (§3).

## 2. The tool rule, priced alone

| | R-s1-runs | Base |
|---|---|---|
| sites covered | 28 of 151 | 28 of 150 |
| flagged tests that hold a covered site (pooled) | 60% | 18% |
| flagged tests the rule clears (no other site left) | 1.1% (0.8 points) | 3.7% (1.9 points) |
| on the widest key, pooled | 72.3% → 71.5% | 52.0% → 50.1% |
| keep their key, pooled (worker to closure) | 47.1% to 67.8% | 60.0% to 75.1% |
| `orchestrator`: widest / keep | 100% / 22.5%–49.6% (unchanged) | 42.4% / 57.1%–68.6% |
| `fused-memory`: widest / keep | 100% / 30.5%–64.3% (unchanged) | 100% / 30.5%–64.3% (unchanged) |

Every covered site is in a class. Only one has a first-party base the resolver followed:
`memory_consolidator.py::MemoryConsolidator._render_required_sections` also keys `reconciliation/stages/base.py`. For the others,
the rule costs only object-id keying of the class's own file: `artifacts.py`, `mem0_write_retry.py`, `token_pricing.py`, and so on.

**The ten largest sites it does not cover** (R-s1-runs order):
1. `config.py::MergeDeepConfig._validate_depth_table`: checks that two columns of the depth table descend, using
   `getattr(row, column)` for `column in ('min_pass_estimate', 'depth')`. Covered by the constant-name extension.
2. `config.py::OrchestratorConfig._validate_models_in_allowlist`: for every role field of `ModelsConfig`, reads
   `getattr(self.backends, role, 'claude')` and `getattr(self.models, role)` and checks the model against the allowlist. The names
   range over a pydantic model's fields, and the object is an attribute of `self`. Neither rule covers it, and it alone keeps every
   `orchestrator` test on the widest key under R.
3. `config.py::OrchestratorConfig._honor_deprecated_simple_task_scalars`: reads `self.__dict__['simple_task_budget_usd']` (and
   `…max_turns`) to skip pydantic's deprecation warning. The keys are literals. Covered by the extension.
4. `fused-memory/tests/_fm_httpx_leaks.py::track_async_httpx_clients`: wraps `httpx.AsyncClient.__init__` to track clients, and
   reads and stamps a sentinel attribute named by the module constant `_TRACK_SENTINEL`. Covered by the extension, which is what
   clears `fused-memory`.
5. `merge_lane/__init__.py`'s module `__getattr__`: lazy re-exports through a literal table and `importlib.import_module`. A rule that
   reads the table as imports would cover it.
6. `orchestrator/tests/_orch_helpers.py::pydantic_spec`: builds a `spec_set` list for mocks from `inspect.getmembers(model)` and
   `getattr(model, name)`. It is a test helper.
7. `routing.py::resolve_route`: `hasattr`/`getattr(config.budgets | max_turns | effort, key)` for the role's config key.
8. `routing.py::configured_model`: `getattr(models, _config_key(role))`.
9. `artifacts.py::Plan.to_json`: `getattr(self.lifecycle, name)` over `_LIFECYCLE_KEYS`. The object is an attribute of `self`, so
   rule A does not apply.
10. `workflow.py::TaskWorkflow._invoke`: `getattr(timeouts_cfg, role_key, None)`.

Five of the ten (2, 7, 8, 10 and `_backend_for` at rank 15) are one pattern: a per-role key looked up on a pydantic config model
(`ModelsConfig`, `BackendsConfig`, `BudgetsConfig`, `TimeoutsConfig`, …). A rule for that pattern would need the static type of
the object, from the field annotation of `self.models` or the parameter annotation of `models: ModelsConfig`. It would then key
that config class whole instead. I did not price it.

**The rule plus constant names**, priced alone:

| | R-s1-runs | Base |
|---|---|---|
| sites covered | 36 | 36 |
| on the widest key, pooled | 43.6% | 22.1% |
| keep their key, pooled | 63.5% to 74.6% | 76.7% to 82.1% |
| `orchestrator` | 100% / 22.5%–49.6% (held by #2) | 42.4% / 57.1%–68.6% |
| `fused-memory` | 12.8% / 81.8%–85.4% | 12.6% / 82.5%–86.1% |

## 3. The base key, for comparison

The base's curve is in §1. Its ranking differs only because the base reaches the `orchestrator` clusters in fewer tests: the three
validators in 118 (11.7% pooled) and `PlanLifecycle` in 39 (4.6%). So the `fused-memory` helper comes first, and removing it alone
takes the base from 52.0% to 25.2% on the widest key. Under either key the order of work is the same:
1. the `fused-memory` helper (a constant name);
2. the three `config.py` validators (one constant pair, one literal `__dict__`, and one per-role loop over model fields);
3. `PlanLifecycle` (rule A);
4. `merge_lane/__init__.py`'s `__getattr__`;
5. the per-role config lookups.

With all sites gone the base keeps 87.7% of keys and R-s1-runs 83.4%. At 20 sites removed they keep 81.7%–84.4% and 77.6%–80.4%.

## 4. Readings and limits

- **Functions run at load** are those of the shared worker's empty coverage context, a superset for any one test (as before).
- **P3 as defined here** counts functions run at load in pinned files too. That adds two sites in five tests
  (`escalation/tests/test_git_authority.py::_probe_git_ops`, `fused-memory/tests/test_falkor_edge_search.py::declared_legs`) and
  nothing in the top twenty.
- **Tie order** within a cluster is the order of first appearance. A cluster's sites all have to go before the step shows, so the
  curve at 1, 2 and 3 depends on it, while the curve at 5, 10 and 20 hardly does.
- **The tool rule keys whole only files the resolver can follow.** A base class from a third-party package (`BaseModel`) keys
  nothing, which the brief's rule allows. A covered site with no enclosing class keys its own file; none of the covered sites
  needed that.
- **The constant-name check is static and narrow.** A module constant counts only when bound once to a string literal; a loop only
  when it iterates a literal tuple or list in the same function.
- **Not measured:** test time; a rule for typed config objects; the loaded set per test file (hence the two stand-ins).
- **Check.** Each test's site set, restricted to the tags the earlier run used, reproduces the saved R-s1-runs P3 flags exactly: 0
  mismatches in all nine modules (`bd_results.json`, `saved_flag_mismatches`). The base with every site counted reproduces
  `extras.json`'s 52.0% and 59.1% to 74.5%. An independent command recomputed the starting points straight from `bd/*.json`,
  `inv/*.npz` and `fallback/flags.npz`: R-s1-runs 72.34% on the widest key, keeping 46.84% to 67.60%; base 52.04%, keeping
  59.07% to 74.46%.

## Paths

- `<scratch>/closure2/bd_sites.py <module>` writes the per-test site sets with their tags to `bd/<module>.json`.
- `<scratch>/closure2/bd_price.py` writes the curves, the rules, the site details and the top lists to
  `bd_results.json`.
- Logs: `logs_bd_*.log`, `run_bd.out`.
