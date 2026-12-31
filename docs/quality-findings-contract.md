# Quality findings contract

The single normative contract for every instrument that produces quality
findings about a factory-operated project: `/review`, `/hotspot-survey`,
`/census` and `/review-all`, and any later instrument. Ratified by Leo on
2026-10-04 (rulings recorded in the session that wrote this file). The
skills point here and do not restate it (INV-9).

The instruments answer different questions from different evidence, and
that is deliberate. What this contract makes common is everything that
lets their results be joined, carried forward and not re-derived: how a
finding is identified, graded and located; what a report must pin; how a
finding becomes work without filing a task that already exists; where a
disposition lives; and how one run schedules the next.

## 1. What a finding is

A finding is a claim that a specific part of the code raises the cost or
risk of the next change, in the sense of `docs/code-quality.md`, located
precisely enough that another agent can re-verify it at a later commit.
A live correctness defect (§6) is recorded as a finding too. Everything
else a run learns (counts, trends, caveats, method notes) is report
prose, not a finding.

Every finding carries these fields, in the instrument's committed artefact:

| Field | Shape | Rule |
|---|---|---|
| `key` | `fk-<12 hex>` | §2. Stable across runs and instruments. |
| `area` | one area key | §3. |
| `anchor` | `path/to/file.py::symbol`, `path/to/file.py`, or `slug:<kebab>` | Repo-relative. `::symbol` is the enclosing top-level or class-level definition; a method or associated item is written `::Type.method` (§2 maps Rust's `Type::method` onto it). `slug:` only for a non-code subject (a prompt, a contract, an operating practice). |
| `tags` | list of `h1`..`h14`, `comments`, `tests`, `inv-<n>`, `kind:<instrument kind>` | At least one. `h<n>` are the fourteen heuristics of `docs/code-quality.md`; `comments`/`tests` its two stances; `inv-<n>` a `docs/legibility/design-invariants.md` id. |
| `severity` | `high` \| `medium` \| `low` | §4. |
| `evidence_source` | `present-tree` \| `fix-history` \| `agent-transcripts` \| `metrics` | What the claim rests on. A finding corroborated by two sources lists both. |
| `statement` | one paragraph | The claim, with the measured facts that support it. No proposal in this field. |
| `proposal` | optional paragraph | What would remove the cost, if the instrument has one. Structural proposals are inputs to deliberation (§6), not instructions. |
| `verdict` | `confirmed` \| `weakened` \| `refuted` \| `unverified` | Set by the instrument's verification step; `unverified` only when that step did not run, and the report says why. |
| `disposition` | §7 | The finding's standing after triage. |
| `first_seen` | run id | §5. The run that first recorded the key. |
| `last_seen` | list of run ids | Every later run that re-observed the key appends its own (§9). |
| `supersedes` | list of keys, usually empty | §2. The keys this finding replaces (anchor moved, legacy positional id). |
| `sub_area` | optional free text | A finer location an instrument uses internally (a hotspot cluster); never part of the key. |

## 2. The finding key

```
canonical = f"{area}|{anchor}|{primary_tag}".lower()
key       = "fk-" + sha256(canonical.encode()).hexdigest()[:12]
```

`area` is the plain area key of §3 (never `<area>/<sub>`). `primary_tag`
is the first entry of `tags`. The anchor is normalised before hashing:
repo-relative, forward slashes, a trailing line pin removed (`:N`, `:N-M`
and comma lists of them), surrounding whitespace stripped, and a method or
associated item written `path::Type.method` — a chain of `::` segments after
the file (Rust's `path.rs::Type::method`) is mapped onto that form by
replacing every `::` after the first with `.`. Two instruments
that locate the same cost at the same anchor under the same heuristic
therefore mint the same key without talking to each other, and a re-run
reproduces the key of an unchanged finding.

One implementation mints every key: `shared/src/shared/finding_key.py`
(`plans/census-incremental-prd.md` leaf L3). Until it lands,
`skills/hotspot-survey/scripts/findings_artefact.py key` is the interim
reference; the leaf that lands `finding_key.py` carries a parity test
against that subcommand on a committed fixture, and any other code that
computes a key is replaced by an import of `finding_key.py` when it lands.

A key names a *location and a lens*, not a wording, so a reworded
statement keeps its key. A finding whose anchor moves (symbol renamed,
file split) gets a new key; the run that notices records the old key under
`supersedes` so the chain is followable.

Display ids (`F3`, `merge-queue.4`, `R2`) are per-run conveniences and may
appear beside the key, never instead of it.

## 3. Area vocabulary

The project's area keys are the `subprojects` keys of its
`review/briefing.yaml`, plus `repo` for a cross-cutting finding. There is
no second list. An instrument that works at a finer grain (hotspot
clusters) carries that grain in `sub_area` (§1) and still writes a defined
key in `area`, so keys join across instruments. One rule maps a path to an
area — the project's `review/briefing.yaml` subproject whose member
directory contains the path, with the project's `/review-all` overlay
naming the rule for paths under no member — and every instrument uses it.
One implementation applies it: `shared/src/shared/finding_area.py`, whose
`load_area_map(project_root)` returns an `AreaMap` whose `area_of(anchor)`
gives the area.
A project whose briefing omits a workspace member has a briefing defect,
fixed with `/review-briefing`, not a new area list.

## 4. Severity

One scale, equal to task priority: `high` (the next change in this area
is likely to be wrong or expensive without this), `medium` (a real cost,
contained), `low` (worth doing when the area is next touched). `critical`
is reserved for operational breakage (red main, halted lane) and is never
a quality-finding severity. Instruments that previously used
`warning`/`info` or `impact`×`effort` map onto this scale in their own
reference text and emit only these three values.

## 5. What a report must pin

Every instrument run writes one committed report: a machine-readable
record (JSON) and the markdown rendered from it in the same run, sharing
one basename that carries the run's date and `-<n>` suffix (each
instrument's report-format names its exact pattern). The record is the
source; the rendering is never edited by hand. Its method header is a
`## Method` section whose first element is a fenced ```yaml block, so a
script reads it with one YAML load; the block carries these keys and no
instrument-specific ones outside a `extra:` map:

- `run_id`: `<instrument>-<project_id>-<YYYYMMDD>[-<n>]` (`-<n>` for a
  second run on one day; a rerun never overwrites an earlier report).
- `as_of_sha`: the main commit every anchor was verified against. The
  whole run reads one tree.
- `since`: the previous run's `as_of_sha` (or `none`), so "changed since"
  is a `git diff` and never a date.
- `evidence`: the corpora read and their sizes.
- `verification`: counts of `confirmed / weakened / refuted / unverified`.
- `cost`: agents, subagent tokens where the runtime reports them, wall
  clock.
- `inputs_consumed`: the `run_id` of every other instrument's report this
  run read (§9).

Report homes: `/review` → `review/reports/` (tracked, not gitignored:
every run record and rendering there is committed; files left there by
the pre-contract format carry no `as_of_sha`, are not reports, and may
stay gitignored — `skills/review/SKILL.md` names them);
`/hotspot-survey` and `/review-all` → the project's plans directory;
`/census` → the project's plans directory plus
`docs/legibility/confusion-codebook.yaml`, whose entries carry the
`finding_key` of the finding they record.

## 6. From finding to work

Two routes, chosen by the finding's class, recorded on the finding:

- **Mechanical** (one anchor, no design choice, a competent agent can fix
  it from the statement): the instrument files a curator ticket itself,
  after the dedup protocol in §8.
- **Structural** (spans modules, or chooses between designs, or changes a
  contract): the instrument files nothing. The finding goes to
  deliberation with the human, then a program doc, then `/prd`, which files
  tasks under `planning_mode` and stamps the finding keys (§8) on them.

A live correctness defect (wrong behaviour in landed code today) never
waits for deliberation, whatever the class of the finding that exposed
it: the instrument records the defect as its own mechanical finding (its
anchor, the behaviour, the fix that stops it) and files it by the
mechanical route. Any structural finding behind it still goes to
deliberation, citing the defect's key in its `statement`. `/prd` stamps
only the structural finding's key on the tasks it files, never the
defect's, so a §8 key lookup on the defect finds only the defect's own
task.

A finding whose proposal is "split this file" or "reduce this number" is
structural by definition; heuristic 14's measurement protocol in
`docs/code-quality.md` applies before any split is proposed.

## 7. Dispositions

Exactly one of:

| Disposition | Meaning | Where the truth lives |
|---|---|---|
| `open` | confirmed, not yet routed | the report |
| `filed:<task id>` | work exists | the task store |
| `accepted:<task id>` | will not be fixed, with an owner and a reason | a `cancelled` task carrying the key and `x_acceptance_reason` (§8); a `deferred` task is work postponed, never an acceptance |
| `refuted` | verification rejected the claim | the report, with the refutation |
| `fixed:<sha>` | re-verification at `as_of_sha` found it gone | the report |

There is no separate ledger. The task store is the home of every
disposition that is somebody's decision, so `review/briefing.yaml`
`known_gaps` entries keep only a pointer to the accepting task; a
`known_gaps` entry without one is a defect the next `/review` run reports.
An `accepted` disposition is re-verified like any other finding: if the
accepting task is later `done` or the anchor changes, the finding reopens.

## 8. Filed-task metadata and the dedup protocol

Every task filed from a finding carries, under the Tier-C namespace of
`docs/task-authoring.md`:

```
metadata.x_finding_key   = "fk-…"            # one task may carry several, as a list
metadata.x_finding_run   = "<run_id>"         # the run that filed it
metadata.x_supersedes_task = <task id>        # only when §8 step 1c applies
metadata.x_acceptance_reason = "<text>"       # only on an accepting task (§7), set when it is cancelled
metadata.source          = "<instrument>"     # existing convention
metadata.finding_set_hold = {ruling: "<who, when, which finding>"}
                                              # only on a cleanup set a ruling says is not
                                              # scheduled individually; holds it
```

`finding_set_hold` is not Tier-C: it is a registered submodel
(`shared/src/shared/followup_hold_records.py::FindingSetHold`), validated at
the write boundary. Stamped on every member of a low cleanup set, it holds
the set behind its project's follow-up holder on either filing path, the
ticket path or `planning_mode` (`plans/follow-up-filing-shape-prd.md` §3
decision 9). The instrument confirms the hold on every member it files. A
`planning_mode` answer carries `held_by` when the member was held. On the
ticket path `resolve_ticket` does not return it, so read the task's
`metadata.followup_hold` with `get_task`. The ruling is not enforced on a
member left unheld. The fused-memory log carries a WARNING naming the task
and why, for example a priority above `low`. The report records the member
as unheld rather than assuming it was held.

<!-- findings-defect-pointer:begin  mirrored in docs/quality-findings-contract.md §8 and the three filing skills; pinned by tests/scripts/test_findings_defect_pointer_mirror.py -->
Correctness findings declare `metadata.defects` with `origin = review_instrument` and `ref = finding:<fk-key>`; maintainability findings never do. The entry's shape and the filing recipe are in `docs/task-authoring.md` §8, "Defect keys".
<!-- findings-defect-pointer:end -->

Before filing, in this order, and the report records the step that
decided each finding:

1. **Key lookup.** `find_tasks_by_metadata(project_root, key="x_finding_key",
   value=<key>)` (fused-memory MCP), which matches a list-valued
   `x_finding_key` by membership.
   a. A task in `pending`, `in-progress`, `blocked`, `deferred` or
      `merge-deferred` → disposition `filed:<id>`; do not file. If that
      task is held (it depends on its project's follow-up holder,
      `docs/task-authoring.md` §3.4), append the finding key to its
      `x_finding_key` with `update_task(metadata_mode='additive')`. That
      promotes it with `by=citation` (`ref` = the key), so it dispatches.
      A held task carrying `finding_set_hold` is not appended to: it stays
      held as a set, and an append would not promote it anyway (the
      citation is deferred, `plans/follow-up-filing-shape-prd.md` §3
      decision 14).
   b. A `cancelled` task carrying `x_acceptance_reason` → `accepted:<id>`;
      do not file. A `cancelled` task without it was abandoned, not
      accepted: treat as absent and continue to step 2.
   c. A `done` task → re-verify at `as_of_sha`; if the finding is still
      present, file with `x_supersedes_task` and say so in the title.
2. **Semantic lookup.** `search_tasks` with a paraphrase of the statement at
   `score_threshold ≥ 0.6`; its corpus excludes `deferred` tasks, which is
   why step 1 runs first. A plausible match is read with `get_task` before
   deciding. A plausible match on a held task gets the same append as in
   step 1a, with the same exception for a task carrying `finding_set_hold`,
   and is recorded as `filed:<id>`.
3. **Curator.** The ticket path's own `candidate_key` dedup is the last net,
   never the first.

A run that cannot perform step 1 (store unreachable) files nothing and
says so in its report. A `search_tasks` reply carrying `degraded: true`
reports an embedder or Qdrant outage, which also blinds the curator's own
semantic dedup and leaves only its `candidate_key` net, so it holds the
finding: it is not filed this run, the report records the hold against it,
and the next run retries it. Any other `search_tasks` reply carrying `error` (a transport
failure, or a refusal of that one query) means step 2 was not performed,
never "no match": the finding goes on to step 3, since holding on a
deterministic refusal would strand it on every run, and the report records
against that finding that step 2 did not run.

The lane instruments of §13 follow this protocol with the departures listed there.

## 9. Consumption between instruments

Each instrument reads the others' latest reports as inputs and records
them in `inputs_consumed`:

- `/review` reads the latest hotspot and `/review-all` reports for module
  selection, and the codebook for confusion-dense anchors.
- `/hotspot-survey` seeds its clusters with open findings from every
  instrument that share its areas, and its skeptics re-verify them.
- `/census` matches new sightings against finding keys as well as codebook
  titles, so a confusion at a known anchor attaches instead of minting.
- `/review-all` reads all of the above first and runs an instrument only
  when its `as_of_sha` is stale for the question being asked.

A finding another instrument has already recorded is re-observed, not
re-reported: the later run adds its `run_id` to `last_seen` and, if its
evidence changes the verdict or severity, says which field changed and why.

## 10. Judging against the quality definition

Every prompt that judges code in these instruments carries the quality
definition and tells its agent to tag each finding with the heuristics it
rests on (§1 `tags`). The definition reaches the prompt one of two ways,
never by hand-restating it: an interactive agent in a project that carries
`docs/code-quality.md` is told to `Read` it; a prompt assembled by code, or
one for a project without the file (reify today), embeds the block that
`orchestrator/src/orchestrator/agents/code_quality.py::guidance` renders
from the packaged normative copy. Either way the doc stays the one source.
Measurements the doc lists under "Do not steer by" may appear in a report
as context and never as a ranking, a target or a severity input.

## 11. Scheduling the next run

Cadence is driven by what has landed, not by the calendar, except where a
calendar window is needed to accumulate operational evidence (the census's
transcript window is the one such case today).

Each attended run (`/review`, `/hotspot-survey`, `/review-all`) ends by
filing a two-task trigger chain in the project's task store:

1. **Completion gate** — `task_kind='deterministic'`,
   `before_done.kind='predicate'`, running
   `scripts/check_run_completion.py --run <run_id> --threshold 0.7`
   (project-generic; reads the task store). It computes the weighted share
   of the run's filed tasks that have landed:

   ```
   weight: critical 4, high 3, medium 2, low 1, polish 1; a missing
   priority counts as medium, an unknown value is an error
   landed  = Σ weight(task) for tasks with status done
   pending = Σ weight(task) for tasks in any other status except cancelled
   share   = landed / (landed + pending)        # cancelled tasks count in neither
   ```

   Exit `0` when `share ≥ threshold` (the gate is `done`); exit `75` when
   not yet, which re-arms the gate `before_done.recheck_secs` later
   without escalating; any other exit is an error and escalates. The
   `75` verdict is the one orchestrator change this contract depends on.
2. **Human gate** — `task_kind='deterministic'`, `always_escalates=True`,
   no `before_done`, depending on the completion gate, titled
   `Run /<instrument> on <project_id> (<run_id> landed)`. When it
   dispatches it files an L2 escalation, which the escalation watcher
   routes to a human or spawns as a session. The instrument is never run
   unattended from this gate.

Both tasks carry `metadata.trigger_chain = {role: completion_gate |
human_gate, skill: "<instrument>" (bare name, no slash), run_id: "<run_id>",
superseded_by?: "<run_id>"}` and never `x_finding_run`, so the completion share does not
count the gates themselves. The key is typed and routed on by the runner,
the submit guard and the escalation builder, so it is a Tier-A key rather
than an `x_` annotation; until `plans/completion-driven-triggers-prd.md`
blesses it, writing it costs one `unknown_key` census line per chain task,
which is accepted. One chain per (project, instrument) may be open; a new
run supersedes the old chain before filing its own.

The `75` verdict's presence is probed in the dark-factory checkout (the
factory root, where the predicate script lives), never in the target
project. Until it lands, a deterministic task with neither `before_done`
nor `always_escalates` is rejected at submit, so the chain collapses to
the human gate alone, carrying `milestone: {mode: delayed, after_secs:
259200}` (three days of settling) and depending on the run's `critical` and
`high` tasks (all filed tasks if there are none); it is filed `deferred`
under `planning_mode`, re-stamped `until_condition` (with the echo check of
`docs/task-authoring.md` §9 "Deferring a task") if it is held past its filing
session, gains dependencies as `/prd` sessions file them, and is released to
`pending` once the program's FILED table is complete. A run that files
no tasks files no chain and says so in its report. The exact calls for
both forms, the supersede order and the probe live in
`skills/_shared/filing-the-trigger-chain.md`; skills cite it.

The census is the exception: it stays automated, and its trigger
(`scripts/legibility/census_trigger.py`) fires on the same weighted
completion measure over the tasks its previous run filed, with the
calendar floor kept only as the minimum transcript window.

## 12. Where reasoning lives

Per the Comments stance of `docs/code-quality.md`: the report carries
measurements and claims; a defence of a decision made in deliberation
goes in the program doc or the task record; rationale that must outlive
the run goes in `docs/` with a pointer from the code. A report is never
the home of a rule.

## 13. Lane instruments: the verify cache's stage-1 report, the test-environment census, the cost-class cadence and the test-unit cache

Three lane commands file findings with no human in the run.
`verify-cache-report` (`orchestrator verify-cache report`) files its table 1,
"Depends on what it should not", and its table 3, "Fails only under
observation", once a test has been flagged in three observed passes running.
`verify-cache-env-census` files a test that fails in two censuses running,
per switch. `cost-class-cadence` (`scripts/cost_class_cadence.py`) files a
verify module whose per-pass test cost grew notably since the previous weekly
cost-class baseline. The orchestrator's dispatcher files too, with no command:
a divergence of the test-unit cache, by one of two instruments,
`verify-units-cache` and `verify-units-project`. All five file through one helper,
`orchestrator/src/orchestrator/verify_cache/defect_filing.py::file_rows`. A
row is one site, and one task is filed per site. The report's tables 2 and 4
are structural and file nothing (§6). The spec of the first two is
`plans/verify-result-cache-prd-a7-per-test.md` A7.4 and A7.20; the cadence's
is `docs/test-cost-classes.md`, "The weekly cadence", and the test-unit
cache's `plans/verify-result-cache-prd-a8-recorded-runs.md` A8.6. "Lane
command" below means any of the five, and what the last two do otherwise is
under "The test-unit cache" at the end of this section.

They follow §8 with three departures:

1. **No step 2.** A semantic match needs a reader. Step 1 runs, then step 3.
2. **The run record is a file under the main checkout's `data/`**,
   `data/verify_cache/defect_filing/<lane command>.json`, not a committed
   report, because a lane command cannot commit. It records, for each
   attempt, whether the task server answered the key lookup.
3. **A task that carries the key is never filed again**, whatever its
   status: open, `done`, or `cancelled` with or without
   `x_acceptance_reason`. This replaces steps 1b and 1c for the two verify
   cache instruments. `cost-class-cadence` takes step 1c instead: a key whose
   every carrying task is `done` is filed again, with `x_supersedes_task`
   naming the newest of them, and its title says so. The weekly
   re-measurement is the re-verification. Any other status, `cancelled`
   included, still keeps the key from being filed.

**Anchor.** A frame or a module takes §1's `path::Type.method` or `path`
form. A file a child process reads is anchored `child:<program>:<path>`
(open question 16 of the spec). The program is written repo-relative when
it is tracked and by its file name otherwise. The path is written `~/…`
under the user's home, repo-relative inside the checkout and absolute
otherwise. So the key is reproducible from the row and the same on every
host. The helper refuses an absolute program and a path in the home not
written `~/…`. An anchor is already in §2's normal form; the helper refuses one that
is not (a pytest node id `path::Class::test` is written `path::Class.test`).
The area is §3's rule applied to the anchor. A `child:` anchor lies
under no member and takes `repo`. The cost-class cadence anchors a finding
on its verify module's directory, repo-relative (`orchestrator`,
`tests/scripts`).

**Primary tags**, one per table:

| Lane command | Table | Primary tag |
|---|---|---|
| `verify-cache-report` | 1, Depends on what it should not | `kind:depends-on-what-it-should-not` |
| `verify-cache-report` | 3, Fails only under observation | `kind:fails-only-under-observation` |
| `verify-cache-env-census` | the working-directory list (`--check working-directory`) | `kind:census-working-directory` |
| `verify-cache-env-census` | the home-and-git list (`--check home-and-git`) | `kind:census-home-and-git` |
| `cost-class-cadence` | a verify module's notable growth in per-pass test cost | `kind:cost-class-growth` |
| `verify-units-cache` | a missed input, unstable observations, an unclassified failure | `kind:test-unit-missed-input`, `kind:test-unit-unstable-observations`, `kind:test-unit-unclassified` |
| `verify-units-cache` | the day's summary | `kind:test-unit-cache-storm` |
| `verify-units-project` | an unstable result, a wrong build, a shared path | `kind:test-unit-unstable-result`, `kind:test-unit-wrong-build`, `kind:test-unit-shared-path` |
| `verify-units-project` | the day's summary | `kind:test-unit-project-storm` |

**Severity** (open question 10). A band by the row's summed test time:
`high` at 300 s or more, `medium` at 30 s or more, `low` below. The band is
raised to a floor per table: table 1 `low`, table 3 `medium`, both census
lists `high`, because each failing test holds its switch's predicate. The
cadence's seconds are the module's summed notable growth per pass, and its
floor is `low`.

**Metadata.** §8's `x_finding_key` (a list), `x_finding_run` (the attempt's
run id) and `source` (the lane command's name), plus `x_supersedes_task` on a
cadence finding filed again after a done task. Never `metadata.defects`:
these are test-quality findings, not correctness defects.

**The cap and the hold.** An instrument makes at most `cap` submissions in
any window of its filing interval, by a last-filing stamp in the run record.
Every submission counts, a resubmission included. Rows are taken largest
summed test time first, and rows over the cap are counted "not yet filed".
Rows the caller holds are not filed: the report holds rows under the user's
home until the home switch (H2) has landed. The cost-class cadence's cap is 3
per 144 hours, a window shorter than its week.

**Tickets**, by `skills/_shared/ticket-failure-handling.md`, with three
departures, marked below, because a lane command runs again and again with
no reader to hand a ticket to:

- `created`: filed.
- `combined`: the key is added to the target task's `x_finding_key`. The
  union is written with `update_task(metadata_mode='merge')`, because
  `additive` keeps an old scalar value.
- `refused` or `cancelled`: dropped in the run record and never submitted
  again. Departure: `cost-class-cadence` forgets a dropped key, this one or
  a dropped `failed` below, one filing interval after the drop. Its
  re-measured growth is a new finding, and the curator's refusal applied to
  the old measurement. So a row of the key that a later attempt offers
  while the drop stands is "not yet filed", not dropped, and is carried
  until the drop lapses.
- `failed`: `server_restart` or `unknown_ticket` is resubmitted once, so a
  key is submitted at most twice. Any other reason is dropped. Departure:
  `unknown_ticket` is resubmitted at any resolve, not only when a second
  resolve of an open ticket returns it.
- `pending` or `awaiting_curation`: resolved again at the next attempt,
  never resubmitted. Departure: an open ticket is resolved at every attempt
  until it is decided, not at most twice.

A submitted key stays in the run record until a lookup finds it on a task.
A key waiting to be resubmitted holds no ticket, so it also leaves once its
row is gone.

**Settled.** A row's outcome is settled once a task carries its key or the
curator dropped it (`FilingState.settled`: filed, already keyed, dropped).
Until then the instrument must offer the row again, because the filer
follows a ticket only while it is live, and a key waiting to be resubmitted
leaves the record once its row is gone. The verify-cache instruments' rows
recur on their own. The cost-class cadence keeps its unsettled rows itself
(`docs/test-cost-classes.md`, "The weekly cadence").

**The lookup.** Every attempt looks up the keys of all its rows, held ones
included, and of every ticket in its run record. It calls the task server
even when it has nothing to file. An attempt whose lookup was not answered
in full files and resolves nothing, and records that it was not answered
and how many of its lookups were.

**One attempt at a time.** An attempt holds an exclusive lock on its run
record's `.lock` sibling from reading the record to writing it. An attempt
by the same lane command that begins meanwhile, say a hand-run report
during the lane's own pass, raises `FilingInProgress` before any call and
files nothing, so two attempts cannot both find the window open.

**The test-unit cache.** Its two instruments differ from the rest in these
points:

- *Where a task goes.* `verify-units-cache` files into dark-factory whatever
  project the dispatcher verifies, `verify-units-project` into that project.
  Each keeps its run record in the project the dispatcher verifies. A task
  filed into another project than that carries `filed_from_project`
  (`docs/task-authoring.md` §1, "Filing into another project").
- *Anchor.* `test-unit:<project>/<name> (<class>)`, the name being a test
  program's, a script's or a GUI command's in the cache. A backslash in it is
  written `/`, and every `::` after the first `.`. A day's summary is anchored
  `slug:test-units-<project>-<class>-<day>`. The area is `repo`.
- *Severity.* `high` for a missed input, a wrong build and a summary, `medium`
  for the rest. These rows measure no seconds.
- *A closed task frees its key*, `cancelled` as well as `done`: a divergence
  after it says that the fix did not hold. The new task names the newest of
  them in `x_supersedes_task`. A task that closed before its ticket was read is
  still told to the pins first, because they, not the row, say whether a
  divergence is later than the closing.
- *A closed task is never written to*, since its last write stands for its
  closing. A ticket `combined` into a task that has closed since is filed
  without its key, and a summary that has closed gets no more sites: the
  next pass files a new one.
- *A ticket leaves the run record* once the task it became has been told, not
  once a lookup finds the key. One pass makes several attempts on one record, a
  class at a time and its summary after it, so each names the keys the whole
  pass awaits (`FilingRun.awaited`): those of every pin without a task, and of
  the day's summaries. An awaited key an attempt does not offer keeps its ticket
  and its count of submissions. Any other follows the rule above for a key whose
  row is gone.
- *The cap* is ten tasks per class and UTC day over both instruments, counted
  in the registry (`verify_cache/units/store.py::ClassRecord.filings`), not by
  a last-filing stamp. The rows over it go into the day's summary task, whose
  `x_finding_key` lists their keys beside its own. It is submitted with their
  keys and, in its details, their list. Until its ticket is decided the rows
  are "awaiting ticket" on it, whatever day they are offered again.
- *A dropped key* lapses after 24 hours.
