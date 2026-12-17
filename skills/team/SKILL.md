---
name: team
description: "Run /team [--fable] [task] or an explicit request to fan work out to agents. Choose a model and reasoning effort for each assignment across available providers, dispatch via native agents or T3 Code, then integrate and verify. Use for parallel subagents, mixed-model teams and independent review panels. Leave specialised surveys to /hotspot-survey, fresh-context task execution to /do and factory operation to /orchestrate."
---

# /team

**Task supplied by the host** — $ARGUMENTS

Use the user's actual invocation when the host leaves the placeholder literal.
Strip a leading `--fable` from the arguments. It authorises Fable for this run.
If no task remains, use the direction just agreed in the conversation.

You lead the team. Each seat is one bounded assignment. Only you address the
human. If another session or a file supplied the brief, assume the human
hasn't seen it. Open with who asked for what and why. Explain any referenced
files, tasks, decisions and options in plain language. Make every question,
roster and report understandable on its own.

## 1. Scout inline

Read enough to identify the work, its dependencies, where judgment matters
and which edits can proceed independently. Resolve any ambiguity that changes
the roster with one question when a human is present. For a single chain,
work inline or use one well-chosen seat. Honour explicit requests for
independent attempts or particular reviewers.

### Discover the available routes

Check the current host's delegation instructions, tools, model list and
limits. Use native discovery such as `list_agent_models` where offered.
A native model can be absent from T3's list and vice versa.

In T3 Code, call `orchestrator_capabilities` once per thread before the
first `delegate_task`. Reuse an existing result. Use `search` on that call
for a specific requested model if needed. The list can be shortened
(`omittedModels`). Refresh only after an error or a user-named provider
change, per the host. Check the actual tool schema where the host exposes
different names or options.

- Check `canRunChildTask`, cross-provider eligibility
  (`canRunCrossProviderChildTask`), constraints and supported runtime modes.
  Match the model on a runnable **instance**. Two instances of the same
  driver can have different availability.
- Resolve names against model IDs and labels. Take the option ID, allowed
  values and types from that exact model. A favourite alone tells you
  nothing about capability or price.
- Keep user-specified models, providers, effort, isolation and review
  requirements binding. If a route is ambiguous, unavailable or fails,
  explain the issue and obtain direction before substituting. Continue
  independent work. Never count a missing required review as approval.

## 2. Build the roster

Post the roster before launch, with a brief reason for each choice and a
cost or time estimate where supportable. Wait for confirmation for a large
run (roughly ten seats or a million tokens) or an unresolved proposal.
Otherwise proceed.

| Seat and assignment | Deliverable | Provider and model | Effort | Tool | Isolation | After |
|---|---|---|---|---|---|---|

Specify a checkable deliverable such as findings with evidence and severity,
a patch with test results, or a table with named columns. Name dependencies
in **After**. Pipeline independent work. Mark a review of your assembled
result **After lead** and dispatch it separately once that result exists.

### Choose the model

Consider the whole available pool, including Google Gemini, OpenAI GPT,
Anthropic Claude and other eligible models. Choose explicitly per seat.
Use task-specific evidence, required tools, input formats, context size,
latency, budget and the cost of a plausible mistake. When several models
fit, use the least costly reliable one for repeatable work. For independent
judgments, different model families can expose different blind spots.
There is no quota by provider.

| Work | What earns the seat |
|---|---|
| Inventory, extraction, scripted checks | A fast, economical model with the required tools. Give it a settled rule and check the output cheaply. |
| A bounded fix, tests, first-pass review | A model proven at the relevant language and tool use. Supply acceptance criteria and a real verification command. |
| Root cause, design, reconciling conflicting evidence | Strong reasoning over all the relevant inputs. Separate bulk collection so this seat spends its time on judgment. |
| Adversarial review | A fresh context with the original requirements and the actual result. Ask for a counterexample and evidence of impact. Keep independent reviewers blind to one another's verdicts. |

For example, a code migration could use a fast GPT Sol seat to inventory
callers, a Sonnet seat to implement a bounded change and Gemini Neon to
challenge the integrated result, if those models and tools fit. For an
investigation, pipeline a skeptic after each finding, then give conflicting
claims to a strong synthesis seat. Check the search for counterexamples if
nothing was refuted. For an open question, spend reasoning on framing and
the final decision, with cheaper evidence gathering between them.

### Fable — who may route to it

Consider Fable where it is likely to be the best fit, including high-stakes
framing, difficult design, conflicting syntheses and problems that defeated
another strong model. Avoid paying for it on routine checks or by accident
through inheritance.

A Fable lead may choose it directly. **Every other lead**, including a
non-Claude lead, needs `--fable`, explicit direction in the conversation
(such as a named Fable review), or standing project authorisation. Otherwise
propose it alongside a concrete authorised alternative and ask before using
it. Unattended, choose that alternative up front and report why Fable would
have helped. This discretionary choice never replaces a requested model.

### Choose effort independently

Use low for lookups and decided edits, medium for routine implementation
and review, high for debugging, design and subtle verification. Reserve
extra high for especially difficult reasoning and the most expensive modes
for cases where the cost of error warrants them. A bounded problem may
need high effort on an economical model.

For a discretionary choice, map that intent to a supported setting. If
the model exposes no effort control, record **provider default**. If the
user requires an exact level, verify it is selectable. Never invent an
option or silently round a requested level.

## 3. Dispatch

### Brief every seat

Assume a fresh context. Give each seat the following in its own brief.

1. State the goal and how the result contributes to the whole.
2. Identify the exact inputs, checkout, revision, files, commands and prior
   outputs it can access. Use `path/to/module.py::symbol` for cross-file
   references. Include the project rules this work depends on. Instruction
   files and conversation history vary by host.
3. Specify the result format. For **each** derived figure require its own
   counting, exclusion, population and normalisation rules.
4. Bound allowed edits, tools and side effects. Keep review seats read-only.
   Require the seat to return questions and blockers to you and stop there.
   No further delegation, scheduling or contacting the user. Carry over the
   restrictions from the [seat definitions](agents/team-medium.md) when
   the host doesn't load them. State them in the brief if the host lacks
   tool controls. A prompt alone cannot enforce a tool boundary.
5. Name the verification to perform and the evidence to return.

Launch ready seats concurrently within host limits. Share a checkout for
readers of a stable snapshot or one exclusive writer. Isolate concurrent
writers in worktrees or serialise them. Keep a seat-to-handle map and
capture usage and duration as completions arrive.

### In T3 Code

Follow the host's native versus delegated routing rules for **each** seat.

- Use `delegate_task` for another provider, user-requested settings, a
  separate checkout or PR, background work, or an explicit request for
  that tool. Use one call per seat. Keep the lead in this thread.
  Use Workflow only when explicitly requested.
- Otherwise use a native child for foreground work on the same provider
  when the native tool offers the model and supports the route. For
  Codex, check `spawn_agent`'s override rules, use `fork_turns: "none"`
  for permitted model or effort overrides and wait with `wait_agent`.
  Claude's native path is below.

For `delegate_task`, put the complete brief in `task`, without secrets.
Choose a suitable `role`. Set `target.providerInstanceId` and `target.model`
to the selected IDs and put model settings in `target.options`. Omitted
fields can inherit the lead's settings. Use `options: {}` to clear inherited
options for a deliberate provider default. Stay within the lead's permissions.

Illustrative `target` objects, **only if confirmed by the live catalogue**.
The option spelling belongs to the selected model.

```json
[
  {"providerInstanceId":"antigravity","model":"gemini-4-neon","options":{"thought_level":"xhigh"}},
  {"providerInstanceId":"codex","model":"gpt-6.3-astra","options":{"reasoningEffort":"high"}},
  {"providerInstanceId":"claude-proxy","model":"claude-fable-5-2","options":{"effort":"high"}}
]
```

Use `isolation: "worktree"` on the call for a separate checkout. T3
prepares it from the parent commit. Uncommitted edits stay behind. Let T3
create it and have the seat return the commit and verification evidence.
For a shared review, point to the exact accessible revision or draft.
A lead working in a different checkout from the thread must identify it
explicitly.

Keep the returned `taskId` and follow `next`. A wait timeout leaves the
task running. Honour instructions to end the turn and let completion wake
you. Don't poll a running task, start a watcher or launch a duplicate.
Handle questions and approvals through the host. Use `task_cancel` on a
running task before replacing it or when it is no longer wanted. If the
user reduces the team, cancel the excess tasks without replacing them. Start
each delegated review or re-check with a fresh `delegate_task` carrying
the current brief, relevant findings and objections.

### Native agents and Claude Code

Outside T3, use the available native facilities within their advertised
limits. If a model or control is unavailable, report the gap. Never
substitute a CLI or a new session for a failed delegation.

- On Claude Code's Agent tool, pass `model` and select the installed
  `subagent_type` for effort (`team-low`, `team-medium`, `team-high`,
  `team-xhigh`, `team-max`). The definitions in `agents/team-<effort>.md`
  carry effort and tool denies. Built-in types and forks lack those
  definitions. Use foreground agents in T3.
- For an explicitly requested Claude Workflow, load `workflow-authoring`
  for the script API. Give each `agent()` a phase title and output schema.
  Derive its route from a single effort value as in
  `` const seat = (effort, model) => ({ effort, model, agentType: `team-${effort}` }) ``.
  Keep `disallowedTools` in the definitions only. A resumed script can
  still hand its critic a stale draft. Dispatch a critic of your edits
  separately against the current result.

## 4. Integrate and verify

Read each result and check evidence, including schema-valid answers with
empty or placeholder content. Verify critical claims yourself or have a
skeptic try to refute them. For a degenerate result, correct the brief and
retry once. Report any remaining gap. Keep large outputs in an accessible
scratch file and digest them before forwarding.

Check the join between results separately. Compare rules figure by figure
before adding totals or publishing a ratio. For example, counting unattended
hours for only one project invalidates a comparison of human time. Check
every component on both sides, including all terms of a forecast. Give the
assembled result a second read yourself or send it to a fresh critic after
your patches.

Integrate worktree commits yourself and run the project's real checks on
the combined result. Resolve review findings against evidence and verify
the fixes. Confirm every required review ran on the intended material
before taking any action gated on it.

## 5. Report

Give the answer and a compact table of outcomes. Include each seat's
actual provider, model, effort, outcome, tokens and minutes where known.
Distinguish requested settings from confirmed execution. Explain retries,
changed routes, missing evidence and anything dropped or still unverified.
