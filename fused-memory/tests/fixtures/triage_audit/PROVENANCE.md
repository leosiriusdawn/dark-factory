# Recorded reader replies for the write-triage audit (task 14599, PRD leaf ε)

Every file here is SYNTHETIC. None was captured from a production call, and
none carries a production note: the texts the replies quote are the fixture
constants in `fused-memory/tests/_triage_audit_fixtures.py` (`CHILD_TEXT`,
`PARENT_TEXT`, `LOSS_SPAN`). They were written by hand in the shape each
provider returns, and each one validates as the provider SDK's own response
type (`anthropic.types.Message`, `openai.types.responses.Response`), which is
how the replay double decodes them.

## Shapes

- `opus_*.json`: an Anthropic Messages response body for `claude-opus-5-5`:
  one `text` content block, `model`, and `usage` with `input_tokens` and
  `output_tokens`.
- `astra_*.json`: an OpenAI Responses body for `gpt-6.3-astra`: one output
  message whose `output_text` is the reply, `model` as a dated snapshot
  (`gpt-6.3-astra-2026-11-15`), `status`, and `usage` with
  `output_tokens_details.reasoning_tokens`.
- `*_throttled.json`: not a body but an HTTP error: `status`, `headers` (with
  `retry-after`) and the provider's error `body`. The double raises the SDK's
  `RateLimitError` built from it.

## Placeholders

A reader's item id is opaque and minted per run, so a reply names it as
`{{ITEM_ID}}`; the double substitutes the id from the request's `ITEM <id>`
line. A rendered reply's `previews` is `"{{PREVIEWS:<WORD>}}"`; the double
substitutes one `{"source_id", "clutter": <WORD>}` entry per
`Related note (separate record) · <source id>` label in the request, in order.

## Files

| File | Question | What it is |
|---|---|---|
| `opus_membership.json`, `astra_membership.json` | membership | a one-item shard reply (`SAME`, `EXTENDS`) |
| `opus_harm.json` | harm | a v2 line, HOME YES, CONFLICT NO, LOSS YES with a verbatim `loss_spans` quote |
| `astra_harm.json` | harm | a v2 line, HOME YES, CONFLICT NO, LOSS NO |
| `astra_harm_conflict.json` | harm | a v2 line, CONFLICT YES (CENTRAL, action-changing) with a verbatim `conflict_quote` from each text |
| `opus_harm_unclear.json` | harm | CONFLICT UNCLEAR with an `unclear_reason` |
| `opus_rendered.json`, `astra_rendered.json` | rendered | a rubric line, no missing detail, every preview USEFUL / DISTRACTING |
| `opus_throttled.json`, `astra_throttled.json` | any | HTTP 429 with `retry-after` 120 / 30 |
| `astra_incomplete.json` | harm | `status: incomplete`, reason `max_output_tokens`, a cut text |
| `astra_drifted_model.json` | harm | a valid line answered by `gpt-6.2-astra-2026-09-01`, neither the route's model nor a dated snapshot of it |
| `opus_duplicate_keys.json` | harm | a line repeating the `home` key |
| `opus_non_verbatim_quote.json` | harm | LOSS YES whose span is not in CHILD |
