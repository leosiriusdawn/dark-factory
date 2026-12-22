"""Contract: every key in docs/task-authoring.md §8's Tier-B Canonical column is Tier-A blessed.

Task 4303. The Tier-B table pairs each **canonical** metadata spelling with the
**aliases to avoid**, and its own preamble promises that the aliases "each still
emit ``code=unknown_key`` as a greppable drift signal until the caller is fixed
to use the canonical spelling". That promise is only meaningful if migrating to
the canonical spelling actually CLEARS the warning — which requires the
canonical to be on the Tier-A allowlist (``_BLESSED_METADATA_KEYS`` in
``shared/src/shared/task_metadata.py``). Nothing enforced that.

WHY A MACHINE CHECK, MEASURED NOT PREDICTED. On the base tree ``related_tasks``
was the SOLE violation — measured over the Canonical column, ``prd_path``,
``prd_task_label``, ``invariants`` and ``source_finding_id`` were all blessed
and ``related_tasks`` was not — so §8 told every author to migrate toward a
spelling that still minted a census line, and the drift signal could not
discriminate "used a deprecated alias" from "used the canonical spelling". That
is a CLASS defect, not a one-off: without this guard the next Tier-B row whose
canonical is unblessed silently recreates it, with no test failing.

The consequence is worse than a stray census line. The alias-vs-canonical
distinction is what an operator's ``grep code=unknown_key`` is FOR. When the
canonical warns too, the grep returns the compliant authors alongside the
drifting ones and stops being actionable — and the corpus-dominance evidence
that later blessing rulings rest on gets read off a contaminated count.

IMPORTS THE FROZENSET, NEVER REGEXES THE SOURCE. Borrowed wholesale from the
task-3780 guard next door, whose stated reason applies identically here:
``human_curator_gate`` enters the allowlist through the
``HUMAN_CURATOR_GATE_KEY`` symbol rather than a string literal, so a
source-parsing implementation would silently miss it and report phantom drift —
or be "fixed" by deleting a real entry.

A SEPARATE FILE FROM ``test_task_authoring_blessed_keys_drift.py``, deliberately.
That guard's docstring carries an explicit OUT OF SCOPE clause: it asserts
equality between two enumerations of the same allowlist, "makes NO assertion
about the surrounding prose", and states that "this guard must not be extended
to them" — naming the very paragraphs this table sits among. This is a different
invariant over a different region of the document, so it gets its own markers
and its own failure message.

PLACEMENT IS LOAD-BEARING, not incidental. ``dark-factory-orchestrator.yaml``'s
``test_command`` ends with ``uv run --project shared pytest tests/scripts/
scripts/tests/ --timeout=300``, so a guard here runs under FULL_SUITE and under
merge-role ``merge_verify_breadth: full``, AND runs under the ``shared`` project
so ``from shared.task_metadata import ...`` resolves.

OUT OF SCOPE. This pins a cross-artifact KEY-SET contract — which spellings the
table nominates as canonical, and whether the parser is silent for them. It
asserts NOTHING about prose wording, about the Aliases column, or about the
qualifying paragraphs below the table (the ``esc-3796-1`` two-classes ruling,
the ``related_memory_ids`` note, the ``stage1_finding_id`` note), all of which
sit deliberately OUTSIDE the marker pair and stay unpinned. Note in particular
that the blessed-ALIAS exception the table documents (``origin_finding_id``,
silent by design) is orthogonal to this invariant and is not contradicted by it:
this guard constrains the Canonical column only. Parser BEHAVIOUR for the
individual keys is pinned by ``shared/tests/test_task_metadata.py``; neither
implies the other.

The table rows come from ``tests/scripts/verify_command_invariants.py::marked_table_rows``,
whose ``marked_span`` docstring says why every marker failure is loud.
"""
from __future__ import annotations

import pathlib
import re

import pytest
import verify_command_invariants as vci
from shared.task_metadata import _BLESSED_METADATA_KEYS

pytestmark = [pytest.mark.whole_tree_guard]

REPO_ROOT = pathlib.Path(__file__).parents[2]

TASK_AUTHORING_PATH = REPO_ROOT / "docs" / "task-authoring.md"

# Distinct slug from the `tier-a-blessed-keys-table` pair higher up the same
# document — the two marker pairs are independent.
MARKER_SLUG = "tier-b-canonical-keys"

# `key` — every backtick-quoted name in a cell. Deliberately matched globally
# per cell rather than treating a cell as one key: see `_canonical_keys`.
_BACKTICKED = re.compile(r"`([^`]+)`")


def _table_rows(markdown_text):
    """The Tier-B table's body rows as cell tuples; ``vci.marked_table_rows`` raises on an empty or malformed span."""
    return vci.marked_table_rows(
        markdown_text,
        slug=MARKER_SLUG,
        source="docs/task-authoring.md",
        label="the Tier-B table",
        task="4303",
    )


def _canonical_keys(markdown_text):
    """Every backtick-quoted name in the FIRST cell of each Tier-B row.

    EVERY name, not one per cell. The first row's canonical cell reads
    ``` `prd_path` + `prd_task_label` ``` — two keys joined by " + " inside a
    single cell — so a "one cell is one key" parse silently drops
    ``prd_task_label`` and the invariant stops covering it. That trap is pinned
    by ``test_canonical_cell_with_two_keys_yields_both`` below.

    Returns names in DOCUMENT ORDER (a list, not a set) so a caller can also see
    an accidental double-entry, which set membership alone cannot.
    """
    names = []
    for row in _table_rows(markdown_text):
        # Only the Canonical column (the first cell) is in scope — the Aliases
        # column is deliberately unpinned (they must stay UNblessed, which is
        # asserted as parser behaviour in shared/tests/test_task_metadata.py,
        # not here).
        in_row = _BACKTICKED.findall(row[0])
        assert in_row, (
            f"Tier-B row {' | '.join(row)!r} in docs/task-authoring.md names no "
            f"backticked canonical key — write the canonical spelling in "
            f"backticks or this row is unpinned (task 4303).\n"
            f"Every body row reaches this check, and names are read from the "
            f"first cell only, so a row whose Canonical cell is bare prose "
            f"would otherwise contribute zero names and sail through the "
            f"membership assertion below having pinned NOTHING.\n"
            f"Remedy: backtick the canonical spelling in the first cell. If the row "
            f"genuinely nominates no canonical key, it does not belong inside the "
            f"{MARKER_SLUG!r} span — move it below '<!-- {MARKER_SLUG}:end -->' "
            f"with the other deliberately-unpinned prose."
        )
        names.extend(in_row)
    return names


# --------------------------------------------------------------------------
# Guard-the-guard: the extractor's own behaviour, on synthetic documents.
# --------------------------------------------------------------------------

_HAPPY_DOC = """\
Some preamble prose naming `zeta`, deliberately outside the marker.

<!-- tier-b-canonical-keys:begin -->

| Canonical | Aliases to avoid |
|---|---|
| `alpha` + `beta` | `alfa`, `bta` |
| `gamma` | `gama` |

<!-- tier-b-canonical-keys:end -->

Qualifying paragraphs mentioning `eta`, deliberately outside the marker and
therefore unpinned.
"""

_NO_BEGIN_MARKER_DOC = """\
| `alpha` | `alfa` |
<!-- tier-b-canonical-keys:end -->
"""

_BARE_CANONICAL_CELL_DOC = """\
<!-- tier-b-canonical-keys:begin -->

| Canonical | Aliases to avoid |
|---|---|
| `alpha` | `alfa` |
| the delta family | `dleta`, `delt` |

<!-- tier-b-canonical-keys:end -->
"""

_EMPTY_TABLE_DOC = """\
<!-- tier-b-canonical-keys:begin -->

| Canonical | Aliases to avoid |
|---|---|

<!-- tier-b-canonical-keys:end -->

Prose naming `alpha` outside the marker, which must NOT be picked up.
"""


def test_canonical_keys_extracts_the_marked_table():
    assert _canonical_keys(_HAPPY_DOC) == ["alpha", "beta", "gamma"]


def test_canonical_cell_with_two_keys_yields_both():
    """The " + " trap: one cell can name two canonical keys.

    ``| `prd_path` + `prd_task_label` |`` is a real row in the live table. A
    naive one-key-per-cell parse drops the second name and the invariant
    silently stops covering it — the exact shape of the bug this file exists to
    prevent, reintroduced inside the guard itself.
    """
    keys = _canonical_keys(_HAPPY_DOC)
    assert "beta" in keys, "the second key in a ' + '-joined canonical cell was dropped"
    assert len(keys) > len(_table_rows(_HAPPY_DOC)), (
        "extracted no more keys than there are rows — the ' + '-joined cell is "
        "not being split, so at least one canonical key is unpinned"
    )


def test_canonical_keys_ignores_names_outside_the_marker():
    """Prose above and below the marker is unpinned and must not leak in."""
    keys = _canonical_keys(_HAPPY_DOC)
    assert "zeta" not in keys
    assert "eta" not in keys
    # The Aliases column is out of scope too — those must stay UNblessed.
    assert "alfa" not in keys and "gama" not in keys


def _assert_names_this_guard(excinfo):
    message = str(excinfo.value)
    assert "tier-b-canonical-keys" in message
    assert "task-authoring.md" in message
    assert "4303" in message


def test_canonical_keys_names_its_marker_document_and_task_on_a_missing_marker():
    """A missing opening marker raises, naming this guard's slug, document and task.

    The malformed-marker shapes are the shared helper's contract, pinned once in
    `test_verify_command_invariants.py`; this pins only that the wrapper passes
    this guard's slug, source and task to it.
    """
    with pytest.raises(AssertionError) as excinfo:
        _canonical_keys(_NO_BEGIN_MARKER_DOC)

    _assert_names_this_guard(excinfo)


def test_canonical_keys_refuses_a_table_with_no_key_bearing_rows():
    """The header rows make the span non-blank, so the table helper's no-body-row assertion must refuse it."""
    with pytest.raises(AssertionError) as excinfo:
        _canonical_keys(_EMPTY_TABLE_DOC)

    _assert_names_this_guard(excinfo)


def test_canonical_keys_fails_loudly_on_a_row_naming_no_canonical_key():
    """A body row that yields NO canonical name must raise.

    NOT a broken-marker case: the markers are intact, the span is populated,
    and the extractor returns a perfectly plausible non-empty list. That is what
    makes this the nastier failure of the two — the guard stays GREEN while one
    Tier-B row is silently unpinned.

    THE MECHANISM. Every body row reaches ``_canonical_keys``, which reads names
    out of the first cell only. A row whose Canonical cell is written as bare
    prose therefore contributes zero names and never reaches
    ``_BLESSED_METADATA_KEYS`` — so §8 could nominate a canonical spelling that
    is not blessed, this file's entire reason for existing, and nothing would
    fail without the per-row assertion.

    Same SHAPE as the ``' + '``-joined cell pinned by
    ``test_canonical_cell_with_two_keys_yields_both``: a parsing detail that
    quietly narrows coverage instead of erroring. That one loses one key of two;
    this one loses a whole row.

    ``_BARE_CANONICAL_CELL_DOC`` is deliberately MIXED — a well-formed ``alpha``
    row plus the bare ``the delta family`` row — so the test cannot pass merely
    because the span is empty; it must reject a row even while other rows parse.

    MEASURED AGAINST THE LIVE DOCUMENT, not only the synthetic one, and measured
    on BOTH sides of the fix. Rewriting the real ``| `invariants` | `inv` |`` row
    as ``| the invariants key | `inv` |``:

    - against the version of this file at commit ``631f88d940`` (before the
      per-row assertion existed): **11 passed** — the `invariants` row simply
      stopped contributing a name, ``set(documented) - _BLESSED_METADATA_KEYS``
      only got smaller, and the suite reported success while §8's canonical
      column had gone unpinned. That is the reviewer's gap, reproduced.
    - against this version: **3 failed** — this test's message names the
      offending row verbatim.

    Neither edit was committed. So the assertion catches the real defect on the
    real artifact, not merely its own fixture.
    """
    with pytest.raises(AssertionError, match="names no backticked canonical key"):
        _canonical_keys(_BARE_CANONICAL_CELL_DOC)


# --------------------------------------------------------------------------
# The invariant.
# --------------------------------------------------------------------------


def test_tier_b_marker_pair_is_present_and_non_empty():
    """The live document carries the marker pair around a non-empty table."""
    keys = _canonical_keys(TASK_AUTHORING_PATH.read_text(encoding="utf-8"))
    assert keys, (
        "no canonical keys extracted from the Tier-B table in "
        "docs/task-authoring.md (task 4303) — the invariant below would pass "
        "vacuously"
    )


def test_tier_b_canonical_column_has_no_duplicate_names():
    """A spelling nominated as canonical twice is a table error, invisible to set logic."""
    documented = _canonical_keys(TASK_AUTHORING_PATH.read_text(encoding="utf-8"))
    duplicates = sorted({name for name in documented if documented.count(name) > 1})
    assert not duplicates, (
        f"docs/task-authoring.md's Tier-B Canonical column names {duplicates} "
        f"more than once (task 4303) — a spelling cannot be the canonical target "
        f"of two different rows; the membership assertion cannot see this"
    )


def test_every_tier_b_canonical_key_is_tier_a_blessed():
    """Migrating to a documented canonical spelling must actually clear the warning.

    Reads BOTH sides live: the table from the committed markdown, the allowlist
    by IMPORTING the frozenset (see the module docstring for why never by
    regexing the source).

    MEASURED NON-VACUITY, not assumed. This guard's RED in development was
    scaffolding-shaped — the markers did not exist yet — which proves the
    extractor RUNS, not that the invariant BITES. So it was falsified by hand at
    the commit that added the markers: with the markers in place,
    ``'related_tasks'`` was temporarily removed from ``_BLESSED_METADATA_KEYS``
    and this test FAILED with ``AssertionError: ... nominates ['related_tasks']
    as canonical spelling(s), but they are NOT in _BLESSED_METADATA_KEYS``;
    restoring the entry returned all 11 tests in this file to green. The removal
    was never committed. So the guard demonstrably catches the real bug it was
    written for, rather than only its own missing scaffolding.

    Also measured at that commit: the extractor pulls 5 canonical keys from 4
    table rows, confirming the ``+``-joined first cell really is split on the
    LIVE document and not only on the synthetic one.
    """
    documented = _canonical_keys(TASK_AUTHORING_PATH.read_text(encoding="utf-8"))

    # NON-VACUITY, the code side. `_canonical_keys` already refuses an empty
    # table; an empty frozenset would pass just as vacuously.
    assert _BLESSED_METADATA_KEYS, (
        "_BLESSED_METADATA_KEYS is empty (task 4303) — this invariant would pass "
        "vacuously"
    )

    unblessed = sorted(set(documented) - _BLESSED_METADATA_KEYS)
    assert not unblessed, (
        f"docs/task-authoring.md §8's Tier-B table nominates {unblessed} as "
        f"canonical spelling(s), but they are NOT in _BLESSED_METADATA_KEYS in "
        f"shared/src/shared/task_metadata.py (task 4303).\n"
        f"An author who follows §8 and migrates to one of these will STILL mint "
        f"a code=unknown_key census line, and the table's own preamble — that "
        f"the aliases warn 'until the caller is fixed to use the canonical "
        f"spelling' — becomes false. Worse, the drift signal stops "
        f"discriminating: `grep code=unknown_key` then returns the compliant "
        f"authors alongside the drifting ones and is no longer actionable.\n"
        f"Remedy: bless the key (add it to _BLESSED_METADATA_KEYS AND add its "
        f"row to the table inside the `tier-a-blessed-keys-table` marker in "
        f"docs/task-authoring.md §8 — those two are pinned to each other by "
        f"test_task_authoring_blessed_keys_drift.py and must move in one "
        f"commit), or stop nominating it as canonical."
    )
