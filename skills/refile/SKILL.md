---
name: refile
description: "Move a misfiled task into the project its work belongs to: preview with fused-memory's refile_task_preview, let the human confirm the destination, run refile_task, close the source's listed escalations on the SOURCE project's escalation server, and re-run until the outcome is 'complete'. Use it for a CROSS_REPO_MISFILE block, a misfile premise an L2 names, or 'refile task N into project X'. Never re-create a misfiled task by hand with submit_task plus a cancel."
argument-hint: "<source task id> into <destination project root> [adopt <destination task id>]"
---

# /refile — move a misfiled task into another project

A thin procedure around two fused-memory tools. Their contract (outcomes, refusals, reply
keys) lives in the tool descriptions of `refile_task_preview` and `refile_task`, and in
`fused-memory/src/fused_memory/middleware/task_refile.py`. Read them there; this skill
only orders the calls and names the human's decision.

Arguments: the source project's root and task id, the destination project's root, and a
one-line reason (it becomes the source's `cancel_reason` note, at most 500 characters).

## 0. Does the destination already own the work?

Search the destination before creating anything there:

```
mcp__fused-memory__get_tasks(project_root="<dest root>", statuses=["pending", "blocked", "deferred", "in-progress", "done"], fields=["id", "title", "status"])
mcp__fused-memory__search_tasks(project_root="<dest root>", query="<the source's title>")
```

If a destination task already covers the work, adopt it: pass its id as `dest_task_id` in
every call below. Adoption creates nothing; it stamps that task with the link and leaves its
own dependencies and status as they are.

## 1. Preview

```
mcp__fused-memory__refile_task_preview(source_project_root="<source root>", source_task_id=<id>, dest_project_root="<dest root>", reason="<reason>")
```

Read `refusals` first: a refused preview means `refile_task` would refuse too. Then read the
destination `draft` (or the adopted task), `dependencies`, the `repoint` plan,
`kept_children` and `open_escalations`. A non-null `refile_in_progress` means an earlier run
created the destination and stopped. Go to step 3, which finishes it.

## 2. The human confirms the destination

Show the preview to the human and ask whether the destination project, and the adopted task
if any, is right. Do not run step 3 without that answer: a refile cancels the source.

## 3. Refile

```
mcp__fused-memory__refile_task(source_project_root="<source root>", source_task_id=<id>, dest_project_root="<dest root>", reason="<reason>")
```

Pass the same arguments as the preview, `dest_task_id` included. On `failed`, the reply names
the `step` that did not land and what already `landed`. Fix the cause it reports, then re-run
the same call: it resumes from what the stores show, and never creates a second destination.

## 4. Close the source's escalations

On `awaiting_escalation_closure`, close every record in `open_escalations` by calling
`resolve_issue` with that record's precomputed `close` arguments, unchanged, on the
escalation server at `escalation_server.url`. That is the SOURCE project's server, not
necessarily the one your session's `mcp__escalation__` tools reach. The `close` arguments
carry `project_root`, so a call that reaches the wrong server is refused rather than closing
another project's record that has the same id.

Your session reaches the server its launch checkout's `.mcp.json` names. When that is not
the source project's server, reach that server one of two ways:

- Run the closes from a session launched in the source project's checkout. Its
  `mcp__escalation__resolve_issue` reaches that project's server.
- From a shell in this repo, call the URL with
  `shared/src/shared/mcp_session.py::SyncMcpSession`. It takes the server base, which is the
  URL without its `/mcp` suffix:

  ```
  .venv/bin/python - <<'PY'
  from shared.mcp_post import mcp_server_base
  from shared.mcp_session import SyncMcpSession
  url = '<escalation_server.url>'
  closes = [...]  # each open_escalations[i]['close'], unchanged
  with SyncMcpSession(mcp_server_base(url), client_name='refile') as session:
      for close in closes:
          print(session.call_tool('resolve_issue', close))
  PY
  ```

If `escalation_server.url` is null, `warnings` says the source names no escalation port. Use
a session launched in the source project.

The tool never resolves an escalation itself: the escalation server's resolve path runs the
callbacks and wake-ups a direct queue write would skip.

## 5. Confirm

Re-run step 3 with the same arguments until the outcome is `complete` with `success: true`.
It never reads as done before that: an escalation still open on the source, including one
promoted after the cancel, keeps it at `awaiting_escalation_closure`.

Report the destination's `dest_ref`, the `repointed` rows, any `repend_required` (blocked
dependents to re-pend by hand) and any `warnings`.
