---
name: team
description: "Lead a team of agents, choosing models and reasoning effort across providers and dispatching through native tools or T3 Code. Use for /team [--fable] [task], 'use an agent team', 'fan this out to agents', 'parallelise this with subagents', 'run this as a team and use cheap models where you can', or requests for a mixed-model review panel. Leave specialised surveys to /hotspot-survey, fresh-context task execution to /do and factory operation to /orchestrate."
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

In T3 Code, use `orchestrator_capabilities` once per thread before the
first `delegate_task`. Reuse an existing result. For a mixed team start
with the unfiltered catalogue. For a specific model you can use `search`
on that call. Refresh only after an error or a user-named provider change.
If a filter or `omittedModels` leaves a requested route unconfirmed, say
what the list omitted. Don't infer unavailability or guess its settings.

- Check `canRunChildTask`, cross-provider eligibility
  (`canRunCrossProviderChildTask`), constraints and any listed `runtimeModes`.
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

Post the roster before launch with a brief reason for each choice. Estimate
usage from comparable runs where possible. As a rough historical guide,
a Sonnet seat at medium to high effort used 50–150k tokens in 5–20 minutes.
Mark unknown estimates and avoid extrapolating across providers. Wait for
confirmation before a large run (roughly ten seats or a million tokens).
Otherwise launch independent ready seats. Hold only an unresolved seat
and its dependents. Unattended, report any binding request you cannot
fulfil and the dependent work left undone.

| Seat and assignment | Deliverable | Provider and model | Effort | Tool | Isolation | After |
|---|---|---|---|---|---|---|

Specify a checkable deliverable such as findings with evidence and severity,
a patch with test results, or a table with named columns. Name dependencies
in **After**. Pipeline independent work. Mark a review of your assembled
result **After lead** and dispatch it separately once that result exists.

### Choose the model

Consider the whole available pool, including Google Gemini, OpenAI GPT,
Anthropic Claude and other eligible models. Choose explicitly per seat.
Filter by required tools, input formats and context size. Use the user's
budget and quota guidance, project evaluations, comparable seat outcomes
and native model descriptions to judge fit. Use known prices and remaining
capacity to break ties for repeatable work. If these are unknown, say so.
Try an unfamiliar model on a small, checkable slice before relying on it
for unchecked work. Give consequential judgments to proven models. Different
families can expose different blind spots in independent reviews.

These are starting points when available. Local evidence takes precedence.

| Work | What earns the seat |
|---|---|
| Inventory, extraction, scripted checks | Use a fast model such as Haiku or GPT Luna. Give it a settled rule and check the output cheaply. |
| A bounded fix, tests, first-pass review | Consider Sonnet or GPT Sol for routine engineering. Supply acceptance criteria and a real verification command. |
| Root cause, design, reconciling conflicting evidence | Consider Opus or GPT Astra. Separate bulk collection so this seat spends its time on judgment. |
| Adversarial review | Give a fresh reviewer such as Gemini Neon the original requirements and the actual result. Ask for a counterexample and evidence of impact. Keep independent reviewers blind to one another's verdicts. |

For an investigation, pipeline a skeptic after each finding, then give conflicting
claims to a strong synthesis seat. Check the search for counterexamples if
nothing was refuted. For an open question, spend reasoning on framing and
the final decision, with cheaper evidence gathering between them.

### Fable — who may route to it

Consider Fable where it is likely to be the best fit. Two named cases are
synthesis of conflicting complex reports and adversarial review of that
synthesis. Also consider it for high-stakes framing, difficult design and
problems that defeated another strong model. Avoid paying for it on routine
checks or by accident through inheritance.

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
   When the host doesn't load the Claude seat type, read the shared
   restrictions in [team-medium.md](agents/team-medium.md) beside this
   skill and translate them into the brief. Prohibit managing or spawning
   agents, invoking skills or workflows, scheduling, publishing findings,
   and using T3 orchestration or Playwright tools. Apply available tool
   controls and flag any limits enforced only by instruction.
5. Name the verification to perform and the evidence to return.

Launch ready seats concurrently within host limits. Share a checkout for
readers of a stable snapshot or one exclusive writer. Isolate concurrent
writers in worktrees or serialise them. Keep a seat-to-handle map and
capture usage and duration as completions arrive.

### In T3 Code

Apply the host's routing rules per seat. Use `delegate_task` for another
provider (even with a native agent type), user-requested settings, settings
beyond the lead's, a separate checkout or PR, background work, or an
explicit request for that tool. Otherwise use a same-provider native
foreground child when it offers the model. A background-only native tool
such as some hosts' `invoke_subagent` cannot take that route. Use Workflow
only when explicitly requested in T3.

#### Configure a delegate

Put the whole brief in `task`, without secrets. Select `role` and set
`target.providerInstanceId` and `target.model` from the same catalogue
entry. Build `target.options` as an object keyed by advertised option ID.
For example, where supported, Neon at extra high uses
`{"thought_level":"xhigh"}`, GPT at high uses `{"reasoningEffort":"high"}`
and Claude at high uses `{"effort":"high"}`.

Inspect `inheritedOptions`. For an optionless model or clean provider
defaults, clear inheritance with `options: {}`. For a custom effort, also
override unwanted inherited premium settings with supported defaults
where available. Check the returned model and options against the roster.

`delegate_task` cannot load Claude seat definitions or enforce their
tool denies, even for a Claude model. A `review` role still permits writes
if the environment does. Omit `runtimeMode` unless the user requests a
supervised child. Narrower modes can pause for human approval in the host
UI and do not enforce read-only access. Never exceed the lead's permissions.

#### Choose the checkout

- **Isolated writers.** Check the thread's checkout (`t3_worktree_status`
  if unsure) and its HEAD. T3 creates each `isolation: "worktree"` from
  that commit. Commit prerequisites there first when authorised. If the
  intended base is elsewhere, serialise edits in the intended checkout
  or integrate patches from readers. A path in the prompt cannot change
  T3's base. Never create child worktrees yourself or direct isolated
  writers into a shared path. Have each writer edit only its own checkout,
  verify, commit and return the SHA, branch, path and test results.
- **Reviewers.** Pin the exact integrated commit range and accessible
  checkout. Use worktree isolation when the base matches and write
  isolation matters. For `isolation: "shared"`, compare status and diff
  before and after review. Freeze any uncommitted draft under review.

#### Track completion

Use the default asynchronous dispatch for parallel seats. Reserve `mode: "wait"` for
a result needed this turn (at most 45 seconds). Timeouts, questions and
approval requests end the wait without cancelling the task.

Keep each `taskId` and follow `next`. After a completion wakeup, use
`task_status` if the result wasn't delivered. Reading the `summary` marks
it delivered. Check for `workState: "result_available"` and a successful
outcome. A finished turn with `waiting_for_children` still has live work.
Record each result and advance only seats whose inputs are complete.
When nothing else is ready, end the turn for the next wakeup. Never poll
running peers or launch watchers or duplicates.

Use `task_cancel` by task ID for running seats you replace or no longer
need. Discover deferred tools through the host. Never interrupt the child
thread directly. If the user reduces the team, cancel the excess without
replacement. Each new delegated review or re-check gets a fresh
`delegate_task` with the current brief, relevant findings and objections.

### Native agents and Claude Code

For eligible native seats inside or outside T3, follow the native tool's
limits. For Codex, check `spawn_agent`'s override rules, use
`fork_turns: "none"` for permitted model or effort overrides and wait with
`wait_agent`. Report an unavailable route. Never switch tools, launch a CLI
or open a new session to bypass a failed delegation.

In standalone Claude Code, the user's `/team` invocation opts into team
orchestration. Where the host permits, prefer Workflow for large or
pipelined Claude teams that benefit from schemas and a resumable journal.
Use Agent for small or adaptive teams and when Workflow is unavailable.
In T3, the dispatch rules above take precedence.

- On Claude Code's Agent tool, pass `model` and select the installed
  `subagent_type` for effort (`team-low`, `team-medium`, `team-high`,
  `team-xhigh`, `team-max`). The definitions in `agents/team-<effort>.md`
  carry effort and tool denies. Built-in types and forks lack those
  definitions. Use foreground agents in T3.
- For Claude Workflow, load `workflow-authoring` for the script API.
  Give each `agent()` a phase title and output schema.
  Derive its route from a single effort value as in
  `` const seat = (effort, model) => ({ effort, agentType: `team-${effort}`, ...(model ? { model } : {}) }) ``.
  Pass the chosen model unless deliberately inheriting that same model.
  Keep `disallowedTools` in the definitions only. A resumed script can
  still hand its critic a stale draft. Dispatch a critic of your edits
  separately against the current result.

## 4. Integrate and verify

Read each result and check evidence, including schema-valid answers with
empty or placeholder content. Verify critical claims yourself or have a
skeptic try to refute them. For a degenerate result, correct the brief and
retry once. Use a fresh request ID for a new attempt if you supply one.
Inspect earlier edits before retrying a writer and integrate only the
accepted changes. Report any remaining gap. Keep large outputs in an
accessible scratch file and digest them before forwarding.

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
