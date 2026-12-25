triage_preview_rubric v1

# Reading an earlier record as a briefing shows it

You are shown two texts and asked two questions about how one of them reads.

## The item

Each item is blinded. You are not told what the system did with either text,
which system produced them, how anyone else rated them, or anything from a key
file. Judge the texts only.

- **CHILD** is a note as it was originally written.
- **RENDERED** is an earlier record exactly as a reader of the final briefing
  sees it: the record's own text, any notes grouped under it, and zero or more
  previews labelled "Related note (separate record)". Each preview names its
  source id. CHILD was filed as a separate record, so a reader of the earlier
  record sees CHILD only where RENDERED shows it.

Texts are capped. A cut text ends with a marker such as
`…[truncated, N chars total]`.

## The questions

**MISSING_DETAIL.** Does RENDERED lack a detail of CHILD that a reader relying
on the earlier record needs? Take each thing CHILD says that RENDERED does not
already show or make obvious, and put it to one test: a reader who does
exactly what the earlier record says, or acts on what it states, in the
situation it describes, knowing nothing of CHILD beyond what RENDERED shows:
would they act wrongly, or be unable to finish, without this? This is the
LOSS test of `write_triage_rater_brief_v2.md`, applied to what is visible:
what a preview in RENDERED shows counts as shown. Another route to the same
end, the same thing seen again, provenance, a neighbouring fact, or a
confirmation that something landed never passes the test on its own.

Answer YES or NO. Answer UNCLEAR only when a truncation falls at the point
that decides the answer. When the answer is YES, give `missing_quote`: the
detail RENDERED lacks, copied verbatim from CHILD.

**CLUTTER.** For each preview RENDERED labels "Related note (separate
record)", listed by its source id: the preview is DISTRACTING when it suggests
a different procedure from the earlier record's, or adds no fact useful to the
earlier record's claim. Otherwise it is USEFUL. Answer UNCLEAR when you cannot
tell; an UNCLEAR preview is counted as distracting. Rate every labelled
preview, and only those.

## Output

Write exactly one JSON line, and nothing else:

`{"id": ..., "missing_detail": "YES"|"NO"|"UNCLEAR", "missing_quote": ..., "previews": [{"source_id": ..., "clutter": "DISTRACTING"|"USEFUL"|"UNCLEAR"}], "reason": ...}`

Give `missing_quote` when, and only when, `missing_detail` is YES. `previews`
holds one entry per labelled preview and is empty when RENDERED shows none.
`id` repeats the item's id. `reason` is one sentence naming the detail or the
preview that decided the answer.

Quotes are checked against CHILD. Differences in whitespace and line breaks
are ignored, and nothing else is. A quote that is not found invalidates the
answer.
