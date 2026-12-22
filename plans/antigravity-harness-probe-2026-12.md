# Antigravity CLI (agy) harness probe

Can the eval runner drive Gemini 4 Neon through `agy` on Leo's Antigravity plan sign-in?

- Task 14533, PRD `plans/live-shadow-eval-prd.md` decisions 12, 15 and 16. Leo's ruling at gate
  5393 (esc-5393-1, 2026-12-18). Precedents: `plans/zcode-harness-probe-2026-11.md`,
  `plans/mimo-code-harness-probe-2026-11.md`.
- Measured 2026-12-18, 16:22-16:45Z, by the task 14533 architect on the orchestrator host, from a
  session already under the dark_factory landlock (so `~/.gemini` was read-only to every probe).
- `agy` 1.6.0 at `~/.local/bin/agy` (it self-updated from 1.5.31 at 13:29Z that day).
- Scratch state lived in `/tmp/14533-agy/` and was deleted after the probe, token copies included.
- Section (a2) re-measures sign-in and isolation on agy 1.6.1 (2026-12-20, task 14740). Where it
  and (a) disagree, (a2) holds.

**Verdict: GATE PASSES.** (a) yes, from a provisioned token file, with the session bus pinned at
an unreachable address (a2; on 1.6.1 removing the address is not enough);
(b) yes; (c) yes; (d) yes, with one workspace source to note; (e) yes, through the harness's own
landlock (agy's own `--sandbox` was not needed and not measured); (f) yes; (g) partly: `agy usage`
reads quota exactly, the refusal text itself was not reached; (h) one implementer-step run plus
nine small runs, below.

**Status: built and run live.** Task 14533 built the arm (below, "The arm's shape"). Operator
task 14568 ran three implementer cells and one architect cell on the plan sign-in on 2026-12-20
(below, "Live run"). No shadow cell has run yet. On agy 1.6.1 the provisioning step needs the bus
fully unreachable, and task 14740 owns that fix.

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
  it may revoke the token server-side. *1.6.0-era, superseded by (a2):* "With
  `DBUS_SESSION_BUS_ADDRESS` unset agy falls back to the file and never touches the keyring (its
  log still says 'keyring'). So the arm MUST remove `DBUS_SESSION_BUS_ADDRESS` from the child env:
  that keeps the cell on the arm's own token and keeps the token off the operator's keyring." On
  agy 1.6.1 an unset address is NOT enough: agy then dials `/run/user/<uid>/bus`, and the arm pins
  the address at an unreachable path instead (a2). Not re-established: whether 1.6.0 also dialed
  `/run/user/<uid>/bus` with the address unset, and so whether this 1.6.0 reading held only
  because of the session landlock the probe ran under.
- `agy login --no-browser` exists (browser OAuth with a paste-code fallback on headless Linux),
  and `agy login --status` exits 0 signed in, 1 otherwise.

### (a2) agy 1.6.1, re-measured 2026-12-20 (task 14740)

agy self-updated from 1.6.0 to 1.6.1, and the operator session for gate 14568 (esc-14568-1) found
the (a) recipe no longer isolates it:

- The runbook login `HOME=~/.config/orchestrator/antigravity env -u DBUS_SESSION_BUS_ADDRESS agy
  login --no-browser` (15:23:18Z) wrote the token INTO the desktop keyring: item "Password for
  'antigravity-unified' on 'gemini'" (attributes `service=gemini`, `username=antigravity-unified`).
  It wrote no token file. The HOME got only a 0-byte marker, `.gemini/antigravity-unified-session`.
- `agy login --status` with `DBUS_SESSION_BUS_ADDRESS` unset:
  - (A) an empty HOME holding only that 0-byte marker: signed in as the operator account, rc 0;
  - (B) an empty HOME with no marker: rc 1.
- (C) With `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent` and `XDG_RUNTIME_DIR` unset, agy logs
  "Failed to load stored token from keyring, falling back to file".

Re-measured 2026-12-20, 15:49-15:51Z, by the task 14740 architect: agy 1.6.1 at `~/.local/bin/agy`
(mtime Dec 20 15:25), on the orchestrator host, from a dispatched session (NoNewPrivs=1). The
session's own env had `DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus` and
`XDG_RUNTIME_DIR=/run/user/1000`, and `/run/user/1000/bus` exists. Every probe ran
`env -u DISPLAY -u SSH_AUTH_SOCK HOME=<scratch> ... agy login --status` in `/tmp/14740-agy`
(deleted afterwards). No probe let agy reach the bus: each one either pointed the bus at
`/nonexistent`, or ran under `strace -e inject=connect:error=ECONNREFUSED`, which fails every
`connect()` without performing it.

Static strings of the 1.6.1 binary:

- It is Go, using zalando/go-keyring
  (`google3/third_party/golang/github_com/zalando/go_keyring/...secret_service`) over a
  godbus-style client. It carries `/run/user/%s` and `dbus-session`, which is godbus's uid-based
  bus discovery.
- `FILE_STORAGE` occurs 0 times (`grep -a -c`), so `AGY_ACP_FORCE_FILE_STORAGE` (which T3 sets) is
  not read by 1.6.1.
- Both `antigravity-oauth-token` and `antigravity-oauth-token-unified` are present.

Which bus agy dials (strace, connect injected to fail):

| DBUS_SESSION_BUS_ADDRESS | XDG_RUNTIME_DIR | AF_UNIX connect agy attempted |
|---|---|---|
| unset | unset | /run/user/1000/bus |
| unset | /run/user/1000 | /run/user/1000/bus |
| unset | an empty dir | none, and no keyring log line |
| unix:path=/nonexistent | /run/user/1000 | /nonexistent only, logging `composite_token_storage.go:905] Failed to load stored token from keyring, falling back to file: dial unix /nonexistent: connect: no such file or directory` |

So with the address unset agy falls back to `/run/user/<uid>/bus` whether `XDG_RUNTIME_DIR` is
unset or set to `/run/user/<uid>`, and removing `XDG_RUNTIME_DIR` does not help. Only an
`XDG_RUNTIME_DIR` naming an empty dir stopped the dial, and the conclusion below rejects that as a
barrier. An explicit address is the only thing it dials. With
the bus at `/nonexistent`, agy wrote nothing into an empty HOME.

Which token file 1.6.1 reads. These runs used a fake token (future expiry, fake refresh token)
with `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent`. "Read" means agy reported `not signed in
(saved credentials are expired or revoked)`: it read the fake and the server rejected it. A plain
`not signed in` means it found no file.

| HOME holds | read? |
|---|---|
| .gemini/antigravity-cli/antigravity-oauth-token | yes |
| .gemini/antigravity-cli/antigravity-oauth-token-unified | no |
| marker .gemini/antigravity-unified-session + .gemini/antigravity-cli/antigravity-oauth-token-unified | yes |
| marker + .gemini/antigravity-cli/antigravity-oauth-token | no |
| marker + .gemini/antigravity-oauth-token-unified | no |

strace confirmed this. agy stats `.gemini/antigravity-unified-session` (a bare existence check).
It then opens `.gemini/antigravity-cli/antigravity-oauth-token-unified` when the marker exists,
else `.gemini/antigravity-cli/antigravity-oauth-token`. It also stats
`.gemini/antigravity-cli/cache/antigravity-keyring-unavailable`.

Conclusion:

- Only an explicit, unreachable `DBUS_SESSION_BUS_ADDRESS` keeps agy off the keyring. The arm pins
  `unix:path=/nonexistent` in the child env after its variable scrub
  (`orchestrator/src/orchestrator/agents/agy_backend.py::UNREACHABLE_SESSION_BUS`). `/nonexistent`
  is the path both measurements above used; by Debian policy it must not exist, and the uid cannot
  create it, since `/` is root-owned. `XDG_RUNTIME_DIR` stays inherited: an empty one also
  suppressed the dial, but through agy's keyring detection rather than the bus client's address
  rule, and it would strip the agent's shell of the user runtime dir.
- The marker chooses the sign-in file. The arm reproduces agy's read rule in one place
  (`agy_backend.py::AgySignin`): the provisioned home's marker decides which token it reads, and
  the run home gets the same token relpath, plus the marker when unified. That is also why the
  marker alone, the state a keyring login leaves, reads as no credentials.
- Residual: the agent's own shell inherits the pinned address, so `systemctl --user` and other
  session-bus clients fail inside a cell. That is isolation, not a fault. An agent that
  deliberately re-points the variable at `/run/user/<uid>/bus` is out of scope, like the
  token-file residual in "Isolation summary for the arm".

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
`HOME`/`TMPDIR` at the run home, every `GEMINI_*`, `GOOGLE_*` and `AGY_*` variable removed (no API
key path), then `DBUS_SESSION_BUS_ADDRESS` pinned at `unix:path=/nonexistent` so agy cannot reach
the desktop keyring (a2). Run home: a 0600 copy of the provisioned token at its own relpath, chosen
by agy's marker rule (a2): `.gemini/antigravity-cli/antigravity-oauth-token-unified` beside the
0-byte marker `.gemini/antigravity-unified-session` when the provisioned home holds the marker,
else `.gemini/antigravity-cli/antigravity-oauth-token`; plus `.gemini/config/mcp_config.json` and
`.gemini/GEMINI.md`. Residuals: the token file sits in the run home, readable by the agent's own
`run_command` (agy blocks only its file tools from it), as the MiMo arm's key file is; and the
agent's shell inherits the pinned bus address, so session-bus clients such as `systemctl --user`
fail inside a cell (a2).

## The arm's shape

Built by task 14533 on the ZCode and MiMo Code precedent: a thin dispatch arm over a translation
module that never imports `invoke.py`.

- `orchestrator/src/orchestrator/agents/agy_backend.py` holds the agy knowledge: where the
  sign-in lives (`agy_signin`, an `AgySignin`: `$ORCH_ANTIGRAVITY_HOME`, else
  `<operator config dir>/antigravity`, its token file chosen by agy's marker rule, (a2)), the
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
live `gemini-4-neon-high-antigravity` cells. Its results are in "Live run" below. On agy 1.6.1,
removing `DBUS_SESSION_BUS_ADDRESS` is not enough; see that section and (a2). The provisioning runs
with `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent`, for the reason in (a2): a 1.6.1 login with
the variable merely unset wrote its token into the desktop keyring.

## Claude-harness control

None is possible: Google serves no Anthropic-format endpoint, so Gemini 4 Neon cannot run under
the Claude harness. The arm is unpaired against a control and is compared with production only.

## Not established (live only)

- The text and exit code of a real plan-quota refusal. The live run below met none and did not
  provoke one.
- Whether the weekly bucket's cost per list dollar is stable over a week. The live run below
  measured it within one afternoon only.
- The served-model id when Google re-points `gemini-4-neon`.

## Live run (task 14568, 2026-12-20)

Run by the operator session for gate 14568 (esc-14568-1) on the orchestrator host, from main at
`31da1c2d97`, with agy 1.6.1. agy had self-updated since the probe.

### The sign-in on agy 1.6.1

Running the runbook's provisioning command with `DBUS_SESSION_BUS_ADDRESS` removed did not give a
file sign-in:

- The token went into the desktop keyring as `Password for 'antigravity-unified' on 'gemini'`
  (attributes `service=gemini username=antigravity-unified`). The sign-in home got only a 0-byte
  marker, `.gemini/antigravity-unified-session`.
- agy 1.6.1 falls back to `$XDG_RUNTIME_DIR/bus` when the variable is absent, so removing the
  variable does not keep it off the keyring. (a2) refines the fallback: agy dials
  `/run/user/<uid>/bus` whether `XDG_RUNTIME_DIR` is set or not.

Measured with `agy login --status`, which makes no model call, with the variable removed:

| HOME | bus | result |
|---|---|---|
| empty, holding only the 0-byte marker | `$XDG_RUNTIME_DIR/bus` | signed in to the operator account, rc 0 |
| empty, no marker | `$XDG_RUNTIME_DIR/bus` | not signed in, rc 1 |
| the sign-in home | `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent`, `XDG_RUNTIME_DIR` removed | `falling back to file`, not signed in, rc 1 |

Logging in again with the bus unreachable
(`HOME=~/.config/orchestrator/antigravity DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent env -u XDG_RUNTIME_DIR agy login --no-browser`)
wrote the file `.gemini/antigravity-cli/antigravity-oauth-token-unified` (0600).

- A fresh HOME holding a copy of that file under the arm's name (`antigravity-oauth-token`) signs
  in with the bus unreachable.
- A fresh HOME holding it under its own name does not.
- For this run, `antigravity-oauth-token` in the sign-in home is a symlink to the unified file.

Task 14740 owns the fix: cut the arm's child off the bus completely, take the sign-in from the
1.6.1 file, and correct the runbook in `OPERATIONS.md` and in section (a) above.

### Cells

Every cell was `orchestrator eval --config dark-factory-orchestrator.yaml --task
orchestrator/src/orchestrator/evals/tasks/<fixture>.json --config-name <arm> --timeout <min>`, rc 0.
Every cell ran under `sandbox_backend` `landlock`, and agy ran inside the harness landlock with
the cell write grants.

| cell | fixture | arm | outcome | turns | fresh in / cached / out tokens | list $ |
|---|---|---|---|---|---|---|
| 1 | df_task_12 | gemini-4-neon-high-antigravity | done, 3/3 steps, verify green, 0 blocking | 19 | 70,190 / 609,875 / 8,770 | 0.434 |
| 2 | df_task_13 | gemini-4-neon-high-antigravity | done, 8/8 steps, verify green, 0 blocking | 39 | 139,493 / 2,303,452 / 22,956 | 1.108 |
| 3 | df_task_12 (repeat) | gemini-4-neon-high-antigravity | done, 3/3 steps, verify green, 0 blocking | 23 | 76,906 / 715,844 / 9,586 | 0.482 |
| 4 | df_task_13 | architect-gemini-4-neon-high-antigravity | done, `terminal_kind` `planned`, `plan_steps` 8 | n/a | not recorded | 1.25 |

- Served model: each implementer cell's `dispatched_models.implementer` records
  `served_model_id` `gemini-4-neon` (stream `init.model`). The architect cell's result records
  neither `dispatched_models` nor `candidate_usage`.
- Cost basis: `orchestrator/src/orchestrator/shadow_eval.py::cost_basis_of` gives `subscription`
  for the candidate. `orchestrator/src/orchestrator/evals/shadow_cell.py::charged_credits` gives
  0.0 credits for an Antigravity-plan model. These are plain eval cells, not shadow cells, so no
  shadow-cell row exists to carry either value.
- MCP: every 5 s, a sampler read each run home's `.gemini/config/mcp_config.json` and listed every
  process whose `HOME` was a run home.
  - Every sample listed one server, `plan-tools`.
  - The only processes were agy, `orchestrator.mcp.plan_tools`, and the agent's own pytest, ruff,
    pyright (node) and uv children.
- Writes: in every sample the keyring item kept its modification time, 15:39:51Z, so no cell
  wrote to it. Every run home was gone after its cell.
- The architect cell's judge stage, and several implementer-cell judge attempts, met Claude
  weekly caps on some of the orchestrator's Claude accounts. Those are Claude-side caps, not
  Antigravity: each implementer judge ran on a later account, and the architect cell records
  `invocation_errors` `[{stage: judge, cause: cap_hit}]` with `cap_tainted` false.

### Capacity

`agy usage` `remaining_fraction` was read before and after each cell, and every 30 s during
cells 2 to 4. T3's own agy conversation store was watched over the same windows.

| cell | weekly drop | 5h drop | list $ per whole weekly bucket | list $ per whole 5h bucket |
|---|---|---|---|---|
| 1 | 1.656 pt | 4.623 pt | not used: the operator's own T3 Antigravity session was active inside the window | |
| 2 | 0.695 pt | 3.781 pt | 159 | 29.3 |
| 3 | 0.402 pt | 1.606 pt | 120 | 30.0 |
| 4 | 1.040 pt | 4.159 pt | 120 | 30.1 |
| 2 to 4 together | 2.137 pt | 9.546 pt | **133** | **29.8** |

- The 5-hour bucket is about $30 of list-priced use and is stable across the three clean cells
  (29.3 to 30.1).
- The weekly bucket is about $133 and less stable (120 to 159). The probe's sub-dollar runs gave
  far less per point. Treat the weekly figure as a size, not a price.
- A reading can trail usage by about a minute. After cell 1 ended, the buckets kept falling for
  another minute. One mid-cell reading dipped and then recovered.
- Sessions, at the cells' $0.43 to $1.25 and before the operator's own use:
  - about 24 to 69 per 5 hours;
  - about 106 to 310 per week. At about 4.5 times the 5-hour bucket, the weekly bucket is the
    binding limit over a week.
- The probe's plan-time estimate was 8 to 16 per 5 hours and 33 to 66 per week. Gate 5393's
  sizing of about 25 sampled implementer cells a week fits with wide room.
