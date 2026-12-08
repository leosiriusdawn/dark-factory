---
name: cancel-with-children
description: "Cancel a task together with a disposition for every live child: the tasks spawned from it, the tasks depending on it, and the tasks in other projects depending on it. Use it before cancelling ANY task, on a `cancel_children_undispositioned` refusal, and to resolve a cancel-children residue record (`--late`). Reads `get_cancel_children`, decides each child with the shared decision table, then makes ONE `set_task_status(<id>, 'cancelled', children=..., superseded_by=...)` call, or `resolve_issue(action='abandon', ...)` when an L2 holds the task."
argument-hint: "<task id> [--late] [superseded by <ids>]"
---

# /cancel-with-children — cancel a task and decide every live child

A cancel carries a disposition for every live child, decided before the cancel lands. The contract has one home: shapes, validation, refusal slugs and the decision table's rows are in `shared/src/shared/cancel_dispositions.py`, explained in `plans/cancel-with-children-prd.md` §4–§5. The action vocabulary is in the `set_task_status` and `get_cancel_children` tool descriptions. This skill owns only the procedure around them.

**What to cancel:** $ARGUMENTS

> If the line above is empty, ask which task to cancel. `--late` means the task is already `cancelled` and only its leftover children need deciding (see [Late mode](#late-mode)). `superseded by <ids>` names the task(s) replacing it.

## Invocation

- From a terminal: `/cancel-with-children <id> [--late] [superseded by <ids>]`.
- A session without a terminal (a spawned or dispatched `/escalation-watcher`) invokes this skill through the Skill tool: skill `cancel-with-children`, args `<id> [--late]`, the way `/spawn`'s handoff step 3 invokes `/reflect`.
- The L1 `escalation-watcher-auto` rotation cannot run it: it holds no Skill tool and no `set_task_status`. A residue record must reach L2, where a session that can run it resolves it, so the rotation promotes each one to its own L2 (`skills/escalation-watcher-auto/SKILL.md`, the `scope_violation` residue branch).

## Step 1 — read the children

Call `get_cancel_children(<id>, project_root, superseded_by=[<superseding ids>])`. Each row is one live child, with the facts its decision rests on: `relation`, `named_superseder`, `declared_files_missing_from_main`, `has_live_children`, `depends_on_superseder`, `existing_disposition` and `status`. A row's `id` is its key in `children`; an `external_dependent` row's key is `<project_id>:<id>`.

`external_dependents_checked: false` means the other projects could not be read, so their dependents are unknown, not absent. Do not cancel: ask.

Supply a complete map whatever the view's `enforce` says. With `enforce` false an undispositioned cancel is let through, and every child it leaves undecided becomes a residue record.

## Step 2 — decide each child

Ask the questions in order, per child, and stop at the first yes. Read the child's own description and, for rows 3–5, the superseder's description and plan.

The table below is generated, never hand-edited: it is pasted from `uv run --project shared python -c 'from shared.cancel_dispositions import render_decision_table_markdown as r; print(r())'` and pinned to that render by `tests/scripts/test_cancel_with_children_skill.py`.

<!-- cancel-decision-table:begin (generated from shared/src/shared/cancel_dispositions.py::DECISION_TABLE) -->
| # | question | evidence check | action | report example |
|---|---|---|---|---|
| 0 | Already delivered on main? | child's declared files/behaviour landed under another commit (`git log -S`/`delivered_checks` green) | mark child `done` `found_on_main` BEFORE the cancel (then it is terminal, unlisted) | 3378 |
| 1 | Is the child one of the replacements the superseding act names? | `named_superseder` (in `superseded_by`) | **keep** (default) | 8032–8058, 928/930 |
| 2 | Does it stand on main independent of the parent? | `declared_files_missing_from_main == []` and its description names no parent-branch artifact; `spawned_from` is provenance only | **keep** (U) | 6906, 7007, 8207, 733 |
| 3 | Was its premise the parent's DELIVERY (sequencing, "after N lands", a gate clock)? | relation `dependent`/`both`/`external_dependent`; description references the parent's output | **repoint** onto the superseder(s) (P). This is the class where silence does harm: locally it releases early, cross-project it wedges | 952→1112, 5770→6580, 7738→8891, 6905/7996→8032 |
| 4 | Do its artifacts exist only on the parent's branch or plan, and does a superseder cover its scope? | `declared_files_missing_from_main` non-empty; read the superseder's description/plan for each child item | covered → **fold** into it after copying uncovered items into the superseder's `details` while it is `pending` (F); not covered → **moot** (M) | F: 937/960, F: 7997/7998→8032, F: 5160→5261, M: 6367, M: 771, M: 152 |
| 5 | Partly on main? | some declared files present, some missing | **keep** + `update_task` trimming the child to what main lacks (R) | 261, 792 |
| 6 | Cannot decide (superseder's scope unknown to you)? | — | do NOT cancel the parent yet: ask (watcher → Leo; Stage 2 → recon_report) | — |
<!-- cancel-decision-table:end -->

At a terminal, "ask" means ask the user.

## Step 3 — move a folded child's content first

A `fold` asserts that `into` now covers the child. Make that true before the cancel:

1. List the child's items that `into` does not already cover.
2. `get_task(<into>)` and confirm it is `pending`.
3. `update_task(<into>, details=<its current details plus the uncovered items, citing the child's id>)`.

A superseder that is not `pending` cannot take items. Do not fold into it: keep the child, or ask.

## Step 4 — work bottom-up

A `fold` or `moot` candidate whose row says `has_live_children` is refused until its own children are decided. Run this skill on that child first, with its own map, then come back. For a `fold` child, run it as `/cancel-with-children <child> superseded by <into>`, so the child's own cancel records in `superseded_by` where its scope went. Never `fold` or `moot` an `in-progress` child out from under its agent: keep it, or ask.

## Step 5 — one call, then read the result

Make ONE call: `set_task_status(<id>, 'cancelled', project_root, children={...}, superseded_by=[...])`. A child named in `superseded_by` with no entry defaults to `keep`.

When an L2 escalation holds the task, abandon that L2 instead. An abandon cancels the L2's task and the task of each of its pending members, so run steps 1–4 for each of those tasks and send ONE flat `children` map covering all their children, plus `superseded_by`. `resolution_class` is required at L2. Set `ruled_by_human=True` only when a human ruled on this record and `resolution` cites the ruling; otherwise `False`.

```python
mcp__escalation__resolve_issue(
    escalation_id="esc-5100-1",
    resolution="Abandoned on the user's ruling: superseded by task 30. Child 5101 repointed onto 30; child 5102 kept.",
    action="abandon",
    children={"5101": {"action": "repoint", "onto": [30]}, "5102": {"action": "keep"}},
    superseded_by=[30],
    resolution_class="actionable",
    ruled_by_human=True,
)
```

`orchestrator/tests/test_cancel_with_children_skill_abandon.py` runs this example as written, through a real escalation server and a real orchestrator harness, so keep it one literal call.

On success `set_task_status` lists `executed`: what was done to each child. An abandon's success is the dismissed record, carrying the `children` and `superseded_by` it recorded; the orchestrator then cancels each abandoned task, children before parents. Two keys on it need action:

- `cancel_children_would_refuse`, present while `cancel_children.enforce` is off: the abandon went through, but the children in its `undispositioned` were not decided. Each becomes a residue record; decide them in late mode.
- `task_status_effect: 'none_no_orchestrator'`: nothing was cancelled. Cancel each abandoned task yourself through `set_task_status`, each with its own children from the map, children before parents.

A cancel the orchestrator's gate refuses later comes back as a new L2 `scope_violation` naming the refused children, with the task left blocked: run this skill again for that L2 (`escalation/src/escalation/server.py::resolve_issue`, `orchestrator/src/orchestrator/abandon_cascade.py::file_abandon_refusal`).

A refusal names its slug in `error`, and an abandon's also in `code`; nothing about the parent was written:

- `cancel_children_undispositioned`: a child appeared since step 1. Re-run step 1 and decide the newcomers.
- `cancel_children_invalid`: fix the entry named by `field`, per `reason_code`, and re-send the whole call. For an abandon, a key or target that the abandon itself cancels is also invalid.
- `cancel_children_unknown`: a key is not this task's child (for an abandon: not a live child of any task it cancels). Check the parent id and the keys.
- `cancel_children_nested` (`set_task_status` only): a `fold`/`moot` child has live children. Go bottom-up (step 4).
- `cancel_children_execution_failed` (`set_task_status` only): some dispositions ran, then one failed. Retry the SAME call: the executed steps are idempotent, so it converges.
- `cancel_children_parent_terminal` (abandon only): the task is already terminal. Use late mode, then close the record with `action='close_only'`.
- `cancel_children_unverified` (abandon only): the pre-flight could not read the children; its `cause` says why, and nothing was written. Retry the abandon, or cancel each abandoned task through `set_task_status` with its own children, then close the record with `action='close_only'` (`escalation/src/escalation/abandon_children.py::unverified`).

## Late mode

`--late` is for a task already `cancelled` whose children were never decided: a residue record (`category` `scope_violation`, its `cancel_children` field listing the children, `suggested_action` `/cancel-with-children <parent> --late`), or a cancel that bypassed the contract.

1. `get_cancel_children(<parent>, project_root)` on the cancelled parent.
2. Decide only the live residue: rows without an `existing_disposition` for this parent. Steps 2–4 apply unchanged.
3. `set_task_status(<parent>, 'cancelled', project_root, children={<that subset>})`. Coverage is not required. Expect `{success, no_op, late_disposition, executed}`. A `superseded_by` stamped by a reconciliation-stage caller comes back `superseded_by_stamped: false`.
4. Close with `resolve_issue(<escalation_id>, <resolution>, action='close_only', ...)`: the L2 that holds the residue record when there is one (its cascade closes the record), else the record itself. When that L2 holds more than one residue record, close it only after the late run for each of their parents. Never `abandon` it: the task is already cancelled.

## What this skill never does

- No `defer` disposition, and no `remove_task`.
- No hand repoint through `remove_dependency` / `add_dependency`: `repoint` makes the gate do it, adding the new edge before removing the old.
- Re-scoping a child is `keep` plus your own `update_task`. A child already delivered on main is marked `done` with `done_provenance.kind` `found_on_main` BEFORE the cancel, so it is no longer listed.
