"""Mirror contract: docs/task-authoring.md §8 restates ``_BLESSED_METADATA_KEYS`` exactly.

Task 3780. The Key column of the Tier-A table in ``docs/task-authoring.md``
enumerates the same allowlist that ``shared/src/shared/task_metadata.py``
enumerates in code. Nothing kept the two in step until this guard, and the table
is the copy a task author actually reads before deciding whether a key they are
about to write will manufacture ``unknown_key`` census noise.

WHY A MACHINE CHECK, MEASURED NOT PREDICTED. Task 4372 (landed 2026-08-17, the
day before this guard) blessed ``source_finding_id`` and ``stage1_finding_id``,
then had to mirror both into the doc BY HAND in a separate follow-up commit,
whose message states the hazard outright: "The listing in docs/task-authoring.md
is hand-maintained prose with no sync test, so it drifts silently if not
mirrored by hand." The follow-up landed; the next one might not, and nothing
would have failed.

The drift is not cosmetic. UNDER-listing is the dangerous direction: an author
consulting the doc sees a key absent, concludes it is unblessed, and either
renames a machine-written key under ``x_`` (forking the vocabulary against every
sibling task and blinding its live reader) or files a redundant blessing task.
OVER-listing sends them the other way — they write a key the parser still
censures, and the census line they were told would not appear, appears.

IMPORTS THE FROZENSET, NEVER REGEXES THE SOURCE. ``human_curator_gate`` enters
the set through the ``HUMAN_CURATOR_GATE_KEY`` symbol rather than a string
literal, so a source-parsing implementation of this guard would silently miss it
and report a phantom drift — or, worse, be "fixed" by deleting the real row
from the doc.

PLACEMENT IS LOAD-BEARING, not incidental. ``dark-factory-orchestrator.yaml``'s
``test_command`` ends with ``uv run --project shared pytest tests/scripts/
scripts/tests/ --timeout=300``, so a guard here runs under FULL_SUITE and under
merge-role ``merge_verify_breadth: full``, AND runs under the ``shared`` project
so ``from shared.task_metadata import ...`` resolves.

OUT OF SCOPE. This asserts equality between two committed enumerations of the
same machine-consumed allowlist: the table's Key column and the frozenset. The
Writer, Reader and Meaning cells, and the prose below the table, are unpinned,
and this guard must not be extended to them. Parser BEHAVIOUR is pinned by
``shared/tests/test_task_metadata.py``; neither implies the other.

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

TABLE_SLUG = "tier-a-blessed-keys-table"

_BACKTICKED = re.compile(r"`([^`]+)`")


def _documented_blessed_keys(markdown_text):
    """The backticked key in each Key cell of the table delimited by the Tier-A markers.

    Returns the names in DOCUMENT ORDER (a list, not a set) so the caller can
    also detect an accidental double-entry, which set equality alone cannot see.
    """
    rows = vci.marked_table_rows(
        markdown_text,
        slug=TABLE_SLUG,
        source="docs/task-authoring.md",
        label=(
            "the Tier-A blessed-key table (Key · Writer · Reader · Meaning) that "
            "mirrors _BLESSED_METADATA_KEYS in shared/src/shared/task_metadata.py"
        ),
        task="3780",
    )
    names = []
    for row in rows:
        in_cell = _BACKTICKED.findall(row[0])
        assert len(in_cell) == 1, (
            f"Tier-A row {' | '.join(row)!r} inside the {TABLE_SLUG!r} marker in "
            f"docs/task-authoring.md names {len(in_cell)} backticked keys in its "
            f"Key cell (task 3780) — a Tier-A row's Key cell holds exactly one "
            f"backticked key. Give each key its own row; a cell naming none or "
            f"two would leave a key unpinned or pin one row to two keys."
        )
        names.append(in_cell[0])
    return names


_HAPPY_DOC = """\
This is `_BLESSED_METADATA_KEYS` in `shared/src/shared/task_metadata.py`:

<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | `writer.py::emit` | `reader.py::read` | Names `zeta` in prose. |
| `beta` | authors (prose convention) | none in code | Blessed, not typed. |
| `gamma_delta` | status writers | `zeta` readers | See below. |
| `epsilon` | none (retired 2026-08) | `reader.py::legacy` | Historical carrier. |

<!-- tier-a-blessed-keys-table:end -->

Some qualifying prose mentioning `eta`, deliberately outside the marker and
therefore unpinned.
"""

_HAPPY_KEYS = ["alpha", "beta", "gamma_delta", "epsilon"]

_NO_BEGIN_MARKER_DOC = """\
| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | a | b | c |
<!-- tier-a-blessed-keys-table:end -->
"""

_EMPTY_TABLE_DOC = """\
<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|

<!-- tier-a-blessed-keys-table:end -->

Prose naming `alpha` outside the marker, which must NOT be picked up.
"""

_DECOY_DOC = """\
| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `decoy_before` | a | b | c |

<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | a | b | c |
| `beta` | a | b | c |
| `gamma_delta` | a | b | c |
| `epsilon` | a | b | c |

<!-- tier-a-blessed-keys-table:end -->

| Canonical | Aliases to avoid |
|---|---|
| `decoy_after` | `decoy_alias` |
"""

_TWO_KEYS_IN_ONE_CELL_DOC = """\
<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | a | b | c |
| `alpha` + `beta` | a | b | c |

<!-- tier-a-blessed-keys-table:end -->
"""

_BARE_KEY_CELL_DOC = """\
<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | a | b | c |
| the delta family | `writer.py::emit` | b | c |

<!-- tier-a-blessed-keys-table:end -->
"""

_ALL_PROSE_ROW_DOC = """\
<!-- tier-a-blessed-keys-table:begin -->

| Key | Writer | Reader | Meaning |
|---|---|---|---|
| `alpha` | a | b | c |
| the delta family | a | b | c |

<!-- tier-a-blessed-keys-table:end -->
"""


def test_documented_blessed_keys_extracts_the_marked_table():
    """(a) Only the marked table's Key cells are read, in document order.

    The Writer, Reader and Meaning cells name `zeta` and module paths in
    backticks; none of them may be extracted.
    """
    assert _documented_blessed_keys(_HAPPY_DOC) == _HAPPY_KEYS


def test_documented_blessed_keys_ignores_unmarked_tables():
    """(b) Sibling tables outside the marker are never extracted.

    §8 already carries other tables (the Tier-B canonical-keys table below this
    one, among others). An extractor keyed on "the next table" rather than on
    the marker would pick one up, and the resulting drift report would name
    another table's keys as Tier-A keys.
    """
    assert _documented_blessed_keys(_DECOY_DOC) == _HAPPY_KEYS


def _assert_names_this_guard(excinfo):
    message = str(excinfo.value)
    assert "tier-a-blessed-keys-table" in message
    assert "task-authoring.md" in message
    assert "3780" in message


def test_documented_blessed_keys_names_its_marker_document_and_task_on_a_missing_marker():
    """A missing opening marker raises, naming this guard's slug, document and task.

    The malformed-marker shapes are the shared helper's contract, pinned once in
    `test_verify_command_invariants.py`; this pins only that the wrapper passes
    this guard's slug, source and task to it.
    """
    with pytest.raises(AssertionError) as excinfo:
        _documented_blessed_keys(_NO_BEGIN_MARKER_DOC)

    _assert_names_this_guard(excinfo)


def test_documented_blessed_keys_refuses_a_table_with_no_rows():
    """The header rows make the span non-blank, so the table helper's no-body-row assertion must refuse it."""
    with pytest.raises(AssertionError) as excinfo:
        _documented_blessed_keys(_EMPTY_TABLE_DOC)

    _assert_names_this_guard(excinfo)


def test_documented_blessed_keys_refuses_a_key_cell_with_two_keys():
    """One row, one key: a two-key cell would let one row's prose stand for two keys."""
    with pytest.raises(AssertionError, match="exactly one backticked key"):
        _documented_blessed_keys(_TWO_KEYS_IN_ONE_CELL_DOC)


@pytest.mark.parametrize(
    "doc",
    [_BARE_KEY_CELL_DOC, _ALL_PROSE_ROW_DOC],
    ids=["backticked-writer-cell", "all-prose-row"],
)
def test_documented_blessed_keys_refuses_a_key_cell_with_no_key(doc):
    """A prose Key cell contributes no name, so its row would pin nothing; it must raise.

    In the first fixture the Writer cell is backticked, so no other cell can
    stand in for the Key cell. In the second the row holds no inline code at
    all, so it must still reach this guard rather than be mistaken for a header
    and dropped.
    """
    with pytest.raises(AssertionError, match="exactly one backticked key"):
        _documented_blessed_keys(doc)


def test_task_authoring_marker_pair_is_present_and_non_empty():
    """The LIVE doc carries the marker pair around a non-empty table.

    Separated from the equality assertion below on purpose. If the marker is ever
    deleted outright, this fails with "restore the marker" rather than with a
    whole-allowlist drift report, which would send a reader off editing the table
    instead of the markup that went missing.
    """
    documented = _documented_blessed_keys(
        TASK_AUTHORING_PATH.read_text(encoding="utf-8")
    )
    assert documented, "the marked Tier-A table extracted as empty (task 3780)"


def test_task_authoring_tier_a_listing_has_no_duplicate_names():
    """A key given two rows is a real defect that SET equality cannot see.

    Left unchecked it would survive every future run of the equality assertion
    below, since {a, b} == {a, b} regardless.
    """
    documented = _documented_blessed_keys(
        TASK_AUTHORING_PATH.read_text(encoding="utf-8")
    )
    duplicates = sorted({name for name in documented if documented.count(name) > 1})
    assert not duplicates, (
        f"docs/task-authoring.md's Tier-A table has more than one row for "
        f"{duplicates} (task 3780) — remove the duplicate rows; the "
        f"set-equality assertion cannot see them"
    )


def test_task_authoring_tier_a_listing_mirrors_the_blessed_frozenset():
    """The Tier-A table's Key column must equal ``_BLESSED_METADATA_KEYS`` as a set.

    Reads BOTH sides live: the doc from the committed markdown, the allowlist by
    IMPORTING the frozenset (see the module docstring for why never by regexing
    the source).

    Reports ``missing`` and ``extra`` separately because the two have opposite
    remedies and opposite consequences for a task author — under-listing tells
    them a blessed key is unblessed, over-listing tells them an unblessed key is
    safe to write.

    The guard earned its keep on first contact with real drift: task 3122
    blessed ``files_tagged_empty`` and never mirrored it into the doc, so main's
    listing was silently under-listing it, found only because the guard ran.
    """
    documented = _documented_blessed_keys(
        TASK_AUTHORING_PATH.read_text(encoding="utf-8")
    )

    # NON-VACUITY, the code side. `_documented_blessed_keys` already refuses an
    # empty doc table; an empty frozenset would pass just as vacuously.
    assert _BLESSED_METADATA_KEYS, (
        "_BLESSED_METADATA_KEYS is empty (task 3780) — this mirror invariant "
        "would pass vacuously"
    )

    missing = sorted(_BLESSED_METADATA_KEYS - set(documented))
    extra = sorted(set(documented) - _BLESSED_METADATA_KEYS)
    assert not missing and not extra, (
        f"docs/task-authoring.md's Tier-A table has drifted from "
        f"_BLESSED_METADATA_KEYS in shared/src/shared/task_metadata.py "
        f"(task 3780).\n"
        f" MISSING from the doc (blessed in code, no row in the table): "
        f"{missing}\n"
        f" EXTRA in the doc (a row says blessed, but the parser still "
        f"censures it): {extra}\n"
        f"MISSING is the dangerous direction: an author consulting the doc sees "
        f"the key absent, concludes it is unblessed, and either x_-renames a "
        f"machine-written key — forking the vocabulary against every sibling "
        f"task and blinding its live reader — or files a redundant blessing "
        f"task. EXTRA sends them the other way: they write a key the parser "
        f"still censures. If you just blessed or unblessed a key, add or remove "
        f"the key's row in the table inside the `tier-a-blessed-keys-table` "
        f"marker."
    )
