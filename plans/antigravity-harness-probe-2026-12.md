# Antigravity CLI (agy) harness probe

Can the eval runner drive Gemini 4 Neon through `agy` on Leo's Antigravity plan sign-in?

- Task 14533, PRD `plans/live-shadow-eval-prd.md` decisions 12, 15 and 16. Leo's ruling at gate
  5393 (esc-5393-1, 2026-12-18). Precedents: `plans/zcode-harness-probe-2026-11.md`,
  `plans/mimo-code-harness-probe-2026-11.md`.
- Measured 2026-12-18, 16:22-16:45Z, by the task 14533 architect on the orchestrator host, from a
  session already under the dark_factory landlock (so `~/.gemini` was read-only to every probe).
- `agy` 1.6.0 at `~/.local/bin/agy` (it self-updated from 1.5.31 at 13:29Z that day).
- Scratch state lived in `/tmp/14533-agy/` and was deleted after the probe, token copies included.

**Verdict: GATE PASSES.** (a) yes, from a provisioned token file, with D-Bus removed;
(b) yes; (c) yes; (d) yes, with one workspace source to note; (e) yes, through the harness's own
landlock (agy's own `--sandbox` was not needed and not measured); (f) yes; (g) partly: `agy usage`
reads quota exactly, the refusal text itself was not reached; (h) one implementer-step run plus
nine small runs, below.

**Status: built, awaiting its live run, not measured.** Task 14533 builds the arm (below, "The
arm's shape"). No shadow cell has run on the plan sign-in: that needs the orchestrator's own
sign-in file, which only Leo can create (browser OAuth). Until operator task 14568 provisions it
and runs the first live cells, every figure for the arm in a real cell is unmeasured, and the arm
skips as `no_credentials`.

## (a) Sign-in from an orchestrator child, without a browser

Where the state lives:

- The CLI keeps its state under `$HOME/.gemini/antigravity-cli/`, and its sign-in either in the
  desktop keyring (Secret Service over D-Bus, item label `Password for 'antigravity' on
  'gemini'`, attributes `service=gemini username=antigravity`) or, when no keyring is reachable,
  in the file `$HOME/.gemini/antigravity-cli/antigravity-oauth-token` (0600 JSON:
  `token{access_token, token_type, refresh_token, expiry, expires_in}`, `auth_method`
  (`consumer`), `id_token_email`).
- The default profile (`HOME=/home/leo`) was signed out: `agy models` → `Error: Please sign in to
  view available models.`, rc 1. Leo's interactive sessions run through T3 Code, which gives agy a
  private `GEMINI_HOME` (`~/.t3/userdata/providers/antigravity/<hash>/`) with
  `AGY_ACP_FORCE_FILE_STORAGE=1`, and keeps its token at `<hash>/antigravity-acp/antigravity-oauth-token`.

Measured:

| run | env | result |
|---|---|---|
| `agy models` | `HOME=<tmp>` holding a copy of that token at `.gemini/antigravity-cli/antigravity-oauth-token` | rc 0, model list |
| the same, `agy login --status` | same | rc 0, `Signed in as <operator account> (Google OAuth).` |
| `agy login --status` | `HOME=<empty tmp>`, `DBUS_SESSION_BUS_ADDRESS` unset | rc 1, `Error: not signed in; run 'agy login' to sign in` |
| `agy models` | `HOME=<tmp with token>`, `DBUS_SESSION_BUS_ADDRESS` unset | rc 0; the keyring held 0 antigravity items before and after |

- The copied token's access token had expired 50 minutes earlier. agy refreshed it from the
  refresh token and rewrote the file; the refresh token was unchanged. So a per-run copy of one
  provisioned token file needs no browser and no write-back.
- **Keyring leak, and its fix.** With D-Bus reachable, one probe run (16:25:04Z) copied the file
  token INTO the desktop keyring. From then on every agy on the host was signed in whatever its
  `HOME` (log: `ChainedAuth: authenticated via keyring`), including the default profile. The item
  was deleted by object path over D-Bus (`busctl --user call org.freedesktop.secrets
  /org/freedesktop/secrets/collection/login/16 org.freedesktop.Secret.Item Delete`), after which
  `agy login --status` in the default profile is rc 1 again; `agy logout` was NOT used, because
  it may revoke the token server-side. With `DBUS_SESSION_BUS_ADDRESS` unset agy falls back to the
  file and never touches the keyring (its log still says "keyring"). So the arm MUST remove
  `DBUS_SESSION_BUS_ADDRESS` from the child env: that keeps the cell on the arm's own token and
  keeps the token off the operator's keyring.
- `agy login --no-browser` exists (browser OAuth with a paste-code fallback on headless Linux),
  and `agy login --status` exits 0 signed in, 1 otherwise.

## (b) Model ids and effort

`agy models` (signed in) lists, for Neon: `gemini-4-neon-low`, `gemini-4-neon-medium`,
`gemini-4-neon-high`, `gemini-4-neon-xhigh`. Also listed: Gemini 4 Carbon/Hydrogen and Helium
(low..xhigh), `gemini-pro-orchestrator-neon`, `gemini-pro-orchestrator`, and Claude Opus/Sonnet
5.5 (low..high).

- `--model gemini-4-neon --effort high`: runs; the log says `model alias "gemini-4-neon"
  resolved to "gemini-4-neon-high"`; the stream's `init.model` is `gemini-4-neon`.
- `--model gemini-4-neon-high --effort low`: rc 1 at once, `status: ERROR`, `error: invalid model
  selection ... --model gemini-4-neon-high conflicts with --effort=low`, `finished_reason: error`.
- `--model gemini-4-neon-max`: rc 1, `model gemini-4-neon-max is not recognized ...` plus the list.
- `--effort` accepts `none|low|medium|high|xhigh|max` (help text); Neon offers low..xhigh.

## (c) Output shape

`--output-format json` prints one object:
`{conversation_id, status: "SUCCESS"|"ERROR", response, error?, duration_seconds, num_turns,
usage: {input_tokens, output_tokens, thinking_tokens, cache_read_tokens, total_tokens},
finished_reason?}`. `--output-format stream-json` prints NDJSON: `init` (`conversation_id`,
`init.model`, `init.cwd`, `init.tools` (60 built-ins incl. `call_mcp_tool`, `run_command`,
`write_file`, browser and subagent tools), `init.permission_mode` (`always-proceed` under
`--dangerously-skip-permissions`)), then `step_update` events (`step_index`, `state`
ACTIVE/DONE, `step_type` user_input/agent_response/tool/system_message, `tool_name`,
`tool_info`, `text_delta`, per-response `usage`), then one `result` event with the JSON object above.

Token classes, measured on a run whose second response hit the cache (input 2331, cache_read
7059, output 56 of which thinking 54, total 2387):

- `input_tokens` EXCLUDES `cache_read_tokens` (fresh input only).
- `output_tokens` INCLUDES `thinking_tokens`.
- `total_tokens = input_tokens + output_tokens`; cache reads are not in it.
- No cache-write class is reported.
- The result's usage is the sum over the run's responses.

Served model: stdout carries only `init.model`, the id agy was asked for (after alias resolution
in the log). The conversation store (`$HOME/.gemini/antigravity-cli/conversations/<id>.db`,
sqlite; table `gen_metadata` protobuf) also names auxiliary models (`gemini-3.5-flash-lite`,
`gemini-helium-tiered-xhigh`, `gemini-4-hydrogen-tiered-high`), undecoded. The arm records
`init.model`.

Session id: `conversation_id` (in `init` and `result`). The transcript is the stream itself; the
store is removed with the run home.

Exit codes: 0 success; 1 for a usage or model-selection error (`status: ERROR`); 2 for argument
errors; 3 (changelog) when `--print-timeout` cuts a turn short or a turn ends on a model/agent
error, with an `AGY_ERROR` line and `finished_reason` `print_timeout`/`error`.

Prompt delivery: the prompt can go on stdin, avoiding argv limits: `--input-format stream-json
--output-format stream-json` (no `-p`) with one line
`{"event":"user","message":{"role":"user","content":"<prompt>"}}` then EOF ran one turn, rc 0.
A line without `event` fails `stream input message is missing the "event" field`. `-p` followed
by another flag is refused (rc 2: `-p took "--input-format" as its prompt`).

## (d) MCP isolation

- Per-run servers: `$HOME/.gemini/config/mcp_config.json`, `{"mcpServers": {name: {command, args,
  env?, disabled?}}}` (`agy mcp add` writes exactly that; `url` + headers for http). With HOME at
  the run home, a stdio stub `plan-tools` exposing `mark_step_done` was initialised, listed and
  called through agy's `call_mcp_tool`; the marker recorded `tools/call {"step_id": "step-1"}`.
- Canaries placed at once, each a separate stdio server writing to the same marker:

| source | loaded? |
|---|---|
| `$HOME/.gemini/config/mcp_config.json` (run home) | yes |
| worktree `.agents/mcp_config.json` | **yes** |
| worktree `.mcp.json` | no |
| worktree `.gemini/settings.json` (`mcpServers`) | no |
| worktree `.gemini/mcp_config.json` | no |
| `$HOME/.claude.json` (`mcpServers`) | no |

- So redirecting HOME excludes every user-level server. A repository that tracks
  `.agents/mcp_config.json` would add its servers to a cell: neither dark-factory nor reify tracks
  one today (`git ls-files` shows only `.agents/skills`), and the arm refuses to run when the
  worktree has one.

## (e) Writes confined to the worktree

agy's own permission layer does not confine (`--dangerously-skip-permissions` approves writes
outside the workspace, changelog). The harness's landlock does: agy run under
`shared/src/shared/sandbox/landlock_exec.py --writable <worktree> --writable <run home> -- agy ...`
started, signed in, reached its MCP server and wrote inside the worktree, while both its file tool
(`open ...: permission denied`) and its shell (`bash: ...: Permission denied`) were refused a
write to a directory outside the grants. (landlock_exec always grants `/tmp`, as for every
backend, so the outside target was not under `/tmp`.) `--no-server` keeps agy's language server
embedded: no agy process outlived a run.

## (f) Instruction files

A canary instruction in each file, measured in one run:

| file | read? |
|---|---|
| worktree `AGENTS.md` | yes |
| worktree `GEMINI.md` | yes |
| worktree `CLAUDE.md` | no |
| `$HOME/.gemini/GEMINI.md` | yes |
| `$HOME/.claude/CLAUDE.md` | no |

The operator's `~/.gemini/GEMINI.md` (a link to `~/.claude/CLAUDE.md`) is kept out by the
redirected HOME; the arm writes the role system prompt to the run home's `.gemini/GEMINI.md`. The
worktree's own `AGENTS.md` is the project's, as a Claude cell reads the worktree `CLAUDE.md`.
User-global skills (`~/.agents/skills`, `~/.gemini/config/skills.json`) are likewise out.

## (g) Quota refusal and `agy usage`

`agy usage --output-format json` (no model call) returns `command.data.groups[]`, each
`{name, description, buckets[{id, name, description, window, remaining_fraction, reset_time}]}`.
Signed in on the probe's plan: group `Gemini Models` (Gemini 4 Neon, Carbon, Helium, Hydrogen,
both Orchestrators) with buckets `gemini-weekly` (window `weekly`) and `gemini-5h` (window `5h`);
group `Claude and GPT models` with `3p-weekly` and `3p-5h`. Its description: "Quota is consumed
proportionally to the cost of the tokens."

A refusal was not reached (exhausting the plan would have blocked Leo). From agy's changelog and
binary: a rolling 5-hour limit reports `5-hour usage limit reached`; other texts are `You have
exhausted your quota on this model.`, `RESOURCE_EXHAUSTED` and `NON_RETRYABLE_QUOTA_EXCEEDED`, and
since 1.5.x such errors fail at once rather than retrying. So the arm, on a failed run, reads
`agy usage` in the same run home: a `Gemini Models` bucket at `remaining_fraction` 0 means the
plan refused, whatever the text. The text markers are a fallback, read only when that read is
unusable.

## (h) Capacity

Readings of `remaining_fraction` (`gemini-weekly` / `gemini-5h`), no other Antigravity use on the
host in the window (T3's last conversation write was 15:09Z):

| span | runs | fresh in / cached / out tokens | list $ at 3.00 / 0.15 / 15.00 | weekly | 5h |
|---|---|---|---|---|---|
| 16:30 → 16:36 | 4 small one-turn runs | 47.7k / 23.5k / 2.9k | 0.19 | -1.03 pt | -1.13 pt |
| 16:36:39 → 16:41:08 | 1 implementer-step run (below) | 86,486 / 849,584 / 13,838 | 0.59 | -0.50 pt | -1.98 pt |

The implementer-step run: an export of this repo, one TDD plan step (a new `shared` module and its
tests, pytest RED then GREEN, ruff), the system prompt in the run home's GEMINI.md, run under the
harness landlock with the stub `plan-tools` server: 200 s, 16 model responses, 11 reads, 6
commands, 2 writes, 1 `mark_step_done` call, nothing written outside the worktree.

Reading: consumption is not linear in list dollars (each small session cost about 0.26 pt of the
weekly bucket, the step 0.50 pt), so the figures size, they do not price. A production
implementer session runs a whole plan, several steps and the debug loop; at 3 to 6 times the
measured step it costs about 6 to 12 pt of the 5-hour bucket and 1.5 to 3 pt of the weekly one,
i.e. about 8 to 16 sessions per 5 hours and 33 to 66 per week on this tier, before Leo's own use
(the weekly bucket stood at 66 pt with four days to its reset). Gate 5393's sizing of about 3.6
sampled implementer cells a day (25 a week) fits the weekly estimate only if Leo's own use leaves
that room. The live operator run measures it on real cells.

## Isolation summary for the arm

Child env: the inherited env with secrets removed (`agent_run_home.py::redirected_home_env`),
`HOME`/`TMPDIR` at the run home, `DBUS_SESSION_BUS_ADDRESS` removed, every `GEMINI_*`,
`GOOGLE_*` and `AGY_*` variable removed (no API key path). Run home: the token copy at
`.gemini/antigravity-cli/antigravity-oauth-token` (0600), `.gemini/config/mcp_config.json`, and
`.gemini/GEMINI.md`. Residual: the token file sits in the run home, readable by the agent's own
`run_command` (agy blocks only its file tools from it), as the MiMo arm's key file is.

## The arm's shape

Built by task 14533 on the ZCode and MiMo Code precedent: a thin dispatch arm over a translation
module that never imports `invoke.py`.

- `orchestrator/src/orchestrator/agents/agy_backend.py` holds the agy knowledge: where the
  sign-in lives (`agy_signin_token_path`: `$ORCH_ANTIGRAVITY_HOME`, else
  `<operator config dir>/antigravity`, at `.gemini/antigravity-cli/antigravity-oauth-token`), the
  per-run home (`agy_run_home`), the child env (`agy_spawn_env`), the argv and stdin
  (`agy_argv`, `agy_stdin`), the stream reader and result (`read_agy_run`, `agy_agent_result`) and
  the quota read (`parse_agy_usage`).
- `orchestrator/src/orchestrator/agents/invoke.py` drives `agy` from the existing `gemini`
  backend arm. The retired `gemini` CLI arm is gone.
- The shadow candidate is `gemini-4-neon-high-antigravity` (backend `gemini`, model
  `gemini-4-neon`, effort `high`, implementer role, vendor cloud), registered in
  `orchestrator/src/orchestrator/evals/configs.py::antigravity_candidates`.
- The prompt goes on stdin as one stream-json line. `--print-timeout` carries the wall clock, and
  the runner's watchdog fires 60 s later as a backstop.
- On a failed run the arm reads `agy usage` in the same run home. A `Gemini Models` bucket at 0
  stamps the result as a `RESOURCE_EXHAUSTED` 429, so a plan-quota refusal ends `cap_excluded`,
  never `failed`. A usable read that shows headroom is trusted: the failure stays a failure,
  whatever text agy printed. Only when the read is unusable does one of agy's quota texts, in the
  result's error or agy's stderr, stamp the 429.

## Operator follow-up

Task 14568 (filed by task 14533) provisions the orchestrator's sign-in file and runs the first
live `gemini-4-neon-high-antigravity` cells. The provisioning runs with D-Bus unset, for the
reason in (a). That run is what settles "Not established" below.

## Claude-harness control

None is possible: Google serves no Anthropic-format endpoint, so Gemini 4 Neon cannot run under
the Claude harness. The arm is unpaired against a control and is compared with production only.

## Not established (live only)

- The text and exit code of a real plan-quota refusal.
- Whether the weekly bucket's cost per list dollar is stable over a week.
- The served-model id when Google re-points `gemini-4-neon`.
