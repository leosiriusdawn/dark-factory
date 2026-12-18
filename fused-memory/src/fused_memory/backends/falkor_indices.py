"""FalkorDB index normal form: what SHOULD exist, and what DOES (task 3706, α).

Why this module exists
----------------------
Index provisioning needs to compare two things that arrive in completely
different shapes: the CREATE statements graphiti emits, and the records
``CALL db.indexes()`` returns.  Comparing them ad hoc is how indices go missing
without anyone noticing.  This module defines a single **normal form** and maps
both sides onto it::

    IndexSpec = (label, entity_type, field, index_type)
                 entity_type in {'NODE', 'RELATIONSHIP'}
                 index_type  in {'RANGE', 'FULLTEXT'}

* EXPECTED side — :func:`expected_index_set` parses what graphiti itself emits.
* ACTUAL side — :func:`normalize_index_records` projects ``list_indices()``
  records onto the same form.

A set difference in either direction is then a plain set operation, and a
multi-property index can no longer be misread as "missing" because one side
carried a list where the other carried a scalar.

The four measured FalkorDB statement forms
------------------------------------------
Measured verbatim 2026-08-06 against the installed **graphiti-core 0.28.2**
(pinned open-ended at ``pyproject.toml`` as ``graphiti-core[falkordb]>=0.28.1``)::

    R-node   CREATE INDEX FOR (n:Entity) ON (n.uuid, n.group_id, n.name, n.created_at)
    R-edge   CREATE INDEX FOR ()-[e:RELATES_TO]-() ON (e.uuid, e.group_id, ...)
    FT-node  CALL db.idx.fulltext.createNodeIndex({label: 'Entity', stopwords: [...]},
                                                  'name', 'summary', 'group_id')
    FT-edge  CREATE FULLTEXT INDEX FOR ()-[e:RELATES_TO]-() ON (e.name, e.fact, e.group_id)

No FalkorDB form carries ``IF NOT EXISTS`` (it is a FalkorDB syntax error) and
none carries an index-name token.  The parser also reads the node fulltext form
:func:`plan_index_statements` issues in place of FT-node, which FalkorDB 6.x
refuses (task 14520)::

    CREATE FULLTEXT INDEX FOR (n:Entity) ON (n.name, n.summary, n.group_id)
        OPTIONS {stopwords: [...]}

Why the strict parse is load-bearing
------------------------------------
``GraphProvider`` is a plain ``Enum``, so ``GraphProvider.FALKORDB == 'falkordb'``
is **False**, and ``get_range_indices('falkordb')`` returns the 27-statement
**NEO4J** set with no error at all — the type annotation is not enforced at
runtime.  The regexes below deliberately reject an index-name token and
``IF NOT EXISTS``, so every neo4j statement is unparseable.  That turns the
plain-Enum gotcha into a loud failure: if a future edit regressed to the bare
string, the parse would blow up rather than silently yield the wrong expected
set.  Do not relax the patterns to "be tolerant" — the intolerance IS the check.

Why the two sides differ in strictness (and why that is not a fail-soft)
-----------------------------------------------------------------------
The expected side RAISES on anything it does not recognise; the actual side
PROJECTS onto the normal form and emits no tuple for an index type the form
cannot represent (today: ``VECTOR``).  They fail in opposite directions, so they
want opposite defaults:

* An unparsed UPSTREAM statement makes the expected set SHORT — under-provisioning,
  this PRD's own failure mode recurring.  Must be loud.
* An ACTUAL index the normal form cannot represent is not a surprise and not drift
  to repair.  The PRD defines ``index_type in {RANGE, FULLTEXT}``, VECTOR indices
  legitimately exist on real graphs (graphiti creates them), and the PRD says
  ``unexpected`` is reported but never acted on.  Raising there would turn the
  detector into a false-alarm generator on every real graph.

The projection is NOT a blanket skip.  Every genuine SHAPE surprise still raises
:class:`IndexRecordShapeError`: a ``label`` that is not a non-empty string, an
``entity_type`` outside ``{NODE, RELATIONSHIP}``, a ``field`` that is neither a
string nor a non-empty list, or a property present in ``field`` with no entry in
``type``.  The unrepresentable index TYPE is the *only* thing projected away;
every way a record can be structurally wrong is loud, because each of those means
a column was bound to the wrong thing — the defect this module was written on.

This module deliberately imports nothing from ``graphiti_client`` so the rules
stay unit-testable with a plain import and no client/LLM/embedder stack.  That
isolation is also a HAZARD control: ``FalkorDriver.__init__`` fire-and-forgets
``build_indices_and_constraints()`` when an event loop is running, so a module
that could pull a driver into scope risks creating indices merely by being
imported — destroying esc-3375-1's protected evidence (the current absence of
indices).  Importing this module performs zero I/O.  Its two coroutines,
:func:`read_index_records` and :func:`await_index_catalog_settled`, act only
on a graph or reader the caller passes in.

β's pure planner, and why RANGE and FULLTEXT are treated asymmetrically
----------------------------------------------------------------------
Task 3707 (β) adds :class:`IndexProvisionResult`, :func:`range_create_statement`
and :func:`plan_index_statements` here rather than in ``graphiti_client`` — same
zero-I/O reason, plus it makes D1's "β never issues the upstream composite"
guarantee assertable without a live graph.

MEASURED 2026-08-09 against a seeded trap-state scratch graph (an ``Entity(uuid)``
and a ``RELATES_TO(uuid)`` range index already present):

* Upstream's composite ``CREATE INDEX FOR (n:Entity) ON (n.uuid, n.group_id,
  n.name, n.created_at)`` is rejected WHOLESALE with ``Attribute 'uuid' is
  already indexed``.  One already-present property loses all four.  Worse, that
  rejection is swallowed by ``falkordb_driver.py``'s ``execute_query``, so the
  loss is silent — this is the defect the whole PRD exists to remove.
* The same trap state provisioned per-property: 24 RANGE + 4 FULLTEXT =
  28 statements, **0 failures**, and all 11 previously-lost range fields present
  afterwards (``Entity`` uuid/group_id/name/created_at and ``RELATES_TO``
  uuid/group_id/name/created_at/expired_at/valid_at/invalid_at).  Per-property
  converges to an identical index state while degrading one property at a time.
* The 4 FULLTEXT statements, then issued verbatim from upstream, succeeded
  against that same trap state.  Since task 14520 they are built per label from
  the missing specs instead (PRD ``plans/falkordb-replica-route-resoak-prd.md``
  D5): FalkorDB 6.x refuses upstream's node procedure, and no whole-label form
  can repair a label that already has some fulltext properties.
* Virgin graph: 26 RANGE + 4 FULLTEXT = **30 statements** creating
  ``len(created) == 38 == expected_total`` specs (26 RANGE + 12 FULLTEXT — the 4
  fulltext statements cover 12 specs between them, which is why statement and
  spec counts differ and why accounting is per-SPEC).
* Afterwards ``normalize_index_records(list_indices(g)) == expected_index_set()``
  **exactly** — nothing missing, nothing extra.  That exactness is what makes
  ``already_present == expected_total`` reachable on an idempotent re-run (which
  measured 0 statements issued, ``created == []``, ``failed == []``).  It was
  VERIFIED rather than assumed: this PRD exists precisely because that round-trip
  was silently wrong before task 3706.
* ``CALL db.indexes()`` against a graph KEY that has never been written raises
  ``redis.exceptions.ResponseError: Invalid graph operation on empty key`` —
  live, not hypothetical (PRD D6 names ``autotrade`` and ``mission_control`` as
  registered projects with no graph yet).  The CREATE statements auto-create the
  key, so provisioning from absent is self-healing.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from graphiti_core.driver.driver import GraphProvider
from graphiti_core.driver.falkordb import STOPWORDS
from graphiti_core.graph_queries import get_fulltext_indices, get_range_indices

# The PRD normal form: (label, entity_type, field, index_type).
IndexSpec = tuple[str, str, str, str]

#: The graphiti-core release these patterns were measured against.  Named in
#: failure messages so an operator can tell a version drift apart from a
#: provider mix-up without going digging.
MEASURED_GRAPHITI_VERSION = '0.28.2'


class UnparsedIndexStatementError(ValueError):
    """A statement from graphiti's index generators did not match any known form.

    This RAISES rather than warning-and-skipping, on purpose.  The two sides of
    the seam fail in opposite directions, so they want opposite defaults, and
    this is the side where silence is dangerous: a skipped statement makes the
    expected set SHORT, the diff then reports "nothing missing", and an index
    that was never created is quietly blessed — precisely the failure mode this
    PRD exists to remove (PRD Open Question 1, closed as "fail"; INV-4).

    The message embeds the offending statement verbatim (INV-2 — emit the fact
    the caller actually has) plus the graphiti-core version the patterns were
    measured against, so the reader can immediately tell "graphiti changed its
    syntax" apart from "the wrong provider was passed".
    """


# --- Statement patterns ----------------------------------------------------
#
# Both patterns admit an optional FULLTEXT keyword so the node/edge matcher is
# parameterised on index type rather than duplicated -- a future node-side
# `CREATE FULLTEXT INDEX FOR (n:L) ON (n.p)` is then handled uniformly.
#
# Neither admits an index-name token between INDEX and FOR, nor `IF NOT EXISTS`.
# That rejection is the tripwire documented in the module docstring; it is not
# an oversight.  Text after `ON (...)` is captured and checked by _check_tail.

_RANGE_OR_FULLTEXT_NODE_RE = re.compile(
    r'^\s*CREATE\s+(?P<fulltext>FULLTEXT\s+)?INDEX\s+'
    r'FOR\s*\(\s*(?P<var>\w+)\s*:\s*(?P<label>\w+)\s*\)\s*'
    r'ON\s*\((?P<props>[^)]*)\)(?P<tail>.*)$',
    re.IGNORECASE | re.DOTALL,
)

_RANGE_OR_FULLTEXT_EDGE_RE = re.compile(
    r'^\s*CREATE\s+(?P<fulltext>FULLTEXT\s+)?INDEX\s+'
    r'FOR\s*\(\s*\)\s*-\s*\[\s*(?P<var>\w+)\s*:\s*(?P<label>\w+)\s*\]\s*-\s*\(\s*\)\s*'
    r'ON\s*\((?P<props>[^)]*)\)(?P<tail>.*)$',
    re.IGNORECASE | re.DOTALL,
)

_OPTIONS_KEYWORD_RE = re.compile(r'\s*OPTIONS\s*', re.IGNORECASE)


def _fail(statement: str, why: str) -> UnparsedIndexStatementError:
    """Build the loud error, naming the statement verbatim and the measured version."""
    return UnparsedIndexStatementError(
        f'Unparsed FalkorDB index statement ({why}). Refusing to skip it: a '
        'skipped statement silently shortens the expected index set and turns a '
        'missing index into "nothing to do". Patterns were measured against '
        f'graphiti-core {MEASURED_GRAPHITI_VERSION}; if graphiti changed its '
        'syntax, extend parse_index_statement. If the statement carries an '
        "index name or 'IF NOT EXISTS' it is the NEO4J form, which means a "
        "bare 'falkordb' string reached get_range_indices instead of "
        f'GraphProvider.FALKORDB.\nStatement: {statement}'
    )


_FULLTEXT_CALL_PREFIX = 'CALL db.idx.fulltext.createNodeIndex('
_CONFIG_LABEL_RE = re.compile(r"\blabel\s*:\s*'(?P<label>[^']*)'")
_QUOTED_ARG_RE = re.compile(r"'([^']*)'")


def _closing_brace(text: str, open_idx: int) -> int:
    """The index of the ``}`` that closes the map opening at ``text[open_idx]``, or -1 if none does."""
    depth = 0
    for i in range(open_idx, len(text)):
        if text[i] == '{':
            depth += 1
        elif text[i] == '}':
            depth -= 1
            if depth == 0:
                return i
    return -1


def _parse_fulltext_call(statement: str) -> list[IndexSpec]:
    """Parse ``CALL db.idx.fulltext.createNodeIndex(<config-map>, 'p1', 'p2', ...)``.

    The config map is located by BRACE MATCHING rather than by a regex, and the
    property arguments are taken only from AFTER its closing ``}``.  That split
    point is the whole trick: the map embeds a 33-word quoted, comma-separated
    ``stopwords`` list, so any pattern that scans the statement as a whole picks
    the stopwords up as properties — roughly 36 bogus entries, each of which
    would be reported as a permanently missing index that can never be created.
    """
    open_idx = statement.find('{')
    if open_idx == -1:
        raise _fail(statement, 'fulltext CALL has no { config map')

    close_idx = _closing_brace(statement, open_idx)
    if close_idx == -1:
        raise _fail(statement, 'fulltext CALL config map has unbalanced braces')

    config = statement[open_idx:close_idx + 1]
    label_match = _CONFIG_LABEL_RE.search(config)
    if label_match is None or not label_match.group('label'):
        raise _fail(statement, "fulltext CALL config map has no non-empty 'label:' key")

    # Properties come strictly from AFTER the config map -- never from inside it.
    tail = statement[close_idx + 1:]
    props = [p for p in _QUOTED_ARG_RE.findall(tail) if p]
    if not props:
        raise _fail(statement, 'fulltext CALL listed no property arguments after the config map')

    label = label_match.group('label')
    return [(label, 'NODE', prop, 'FULLTEXT') for prop in props]


def _split_properties(statement: str, var: str, props: str) -> list[str]:
    """Split an ``ON (n.a, n.b)`` property clause into bare property names."""
    names: list[str] = []
    for raw in props.split(','):
        token = raw.strip()
        if not token:
            continue
        prefix = f'{var}.'
        if not token.startswith(prefix):
            raise _fail(statement, f'property {token!r} is not prefixed with {prefix!r}')
        name = token[len(prefix):].strip()
        if not name:
            raise _fail(statement, f'empty property name in {token!r}')
        names.append(name)
    if not names:
        raise _fail(statement, 'the ON (...) clause listed no properties')
    return names


def _check_tail(statement: str, tail: str, index_type: str) -> None:
    """Accept what follows ``ON (...)``: nothing, or on a FULLTEXT index one ``OPTIONS {...}`` map.

    The map is located by brace matching, as in :func:`_parse_fulltext_call`,
    because it holds a quoted, comma-separated stopword list; properties are
    read only from the ``ON (...)`` clause, never from the map.
    """
    if not tail.strip():
        return
    keyword = _OPTIONS_KEYWORD_RE.match(tail)
    if index_type != 'FULLTEXT' or keyword is None or not tail.startswith('{', keyword.end()):
        raise _fail(statement, 'unexpected text after the ON (...) clause')
    close_idx = _closing_brace(tail, keyword.end())
    if close_idx == -1:
        raise _fail(statement, 'the OPTIONS map has unbalanced braces')
    if tail[close_idx + 1:].strip():
        raise _fail(statement, 'unexpected text after the OPTIONS map')


def parse_index_statement(statement: str) -> list[IndexSpec]:
    """Fan one graphiti index statement out to one :data:`IndexSpec` per property.

    Args:
        statement: A single CREATE/CALL statement as emitted by
            ``graphiti_core.graph_queries`` for ``GraphProvider.FALKORDB``.

    Returns:
        One spec per indexed property.  Never an empty list — a statement is
        either fanned out or raises.

    Raises:
        UnparsedIndexStatementError: The statement matched no known FalkorDB
            form.  See the class docstring for why this is not a warn-and-skip.
    """
    # Statement-form dispatch is exhaustive-with-else-raise: no branch may fall
    # through to an empty return (see UnparsedIndexStatementError).
    if statement.lstrip().startswith(_FULLTEXT_CALL_PREFIX):
        return _parse_fulltext_call(statement)

    for pattern, entity_type in (
        (_RANGE_OR_FULLTEXT_NODE_RE, 'NODE'),
        (_RANGE_OR_FULLTEXT_EDGE_RE, 'RELATIONSHIP'),
    ):
        match = pattern.match(statement)
        if match is None:
            continue
        index_type = 'FULLTEXT' if match.group('fulltext') else 'RANGE'
        _check_tail(statement, match.group('tail'), index_type)
        label = match.group('label')
        props = _split_properties(statement, match.group('var'), match.group('props'))
        return [(label, entity_type, prop, index_type) for prop in props]

    raise _fail(statement, 'matched no known FalkorDB index form')


def expected_index_set() -> set[IndexSpec]:
    """The SINGLE home for "what indices should exist" on a FalkorDB graph.

    Derived by parsing what graphiti itself emits, never by restating it (INV-5,
    PRD D3).  β (``ensure_indices``) and δ (``summarize_index_health``) both
    consume this rather than keeping their own copy, so a graphiti upgrade that
    changes the index set is picked up automatically, and one that changes the
    statement SYNTAX fails loudly via :class:`UnparsedIndexStatementError`
    instead of silently shortening the set.

    Deliberately PARAMETERLESS and hard-bound to ``GraphProvider.FALKORDB``.
    MEASURED 2026-08-06: ``GraphProvider`` is a plain ``Enum``, so
    ``GraphProvider.FALKORDB == 'falkordb'`` is **False** and
    ``get_range_indices('falkordb')`` returns 27 NEO4J statements with **no
    error** — the ``(provider: GraphProvider)`` annotation is not enforced at
    runtime.  A ``provider=`` argument would therefore exist only to let a caller
    pass the one value that silently produces the wrong answer.  This repo
    targets FalkorDB, so the parameter buys nothing and costs a live footgun.

    Results are intentionally NOT cached: the call is a handful of regex passes,
    and a cached set would complicate a graphiti upgrade taking effect.

    Returns:
        Every ``(label, entity_type, field, index_type)`` that should exist.

    Raises:
        UnparsedIndexStatementError: graphiti emitted a statement form this
            module does not recognise — see the class docstring.
    """
    statements = list(get_range_indices(GraphProvider.FALKORDB)) + list(
        get_fulltext_indices(GraphProvider.FALKORDB)
    )
    return {spec for statement in statements for spec in parse_index_statement(statement)}


# --- The ACTUAL side: the CALL db.indexes() header -------------------------


class IndexHeaderShapeError(ValueError):
    """``CALL db.indexes()`` did not expose the columns a caller resolves by name.

    Every reader of ``CALL db.indexes()`` must resolve its columns BY NAME, never
    positionally: the live header carries ``options`` at index 3 and
    ``entitytype`` at index 6, and reading the former as the latter is exactly
    the defect task 3706 was opened on — it degraded silently, returning an
    ``OrderedDict`` where ``'NODE'``/``'RELATIONSHIP'`` belonged, and no test
    noticed because they asserted key presence rather than value.

    Subclasses ``ValueError`` so the historical ``list_indices()`` contract
    (``raise ValueError`` on a missing column) is preserved for callers that
    catch it.  The test-side ``_fm_falkor_live.IndexHeaderError`` deliberately
    subclasses ``AssertionError`` instead, because there a header surprise must
    read as a failed test rather than as an error the suite might swallow.
    """


def resolve_header_positions(header, wanted: Mapping[str, str]) -> dict[str, int]:
    """Map each wanted output key to the position of its named FalkorDB column.

    The single home for by-name column resolution over a ``CALL db.indexes()``
    result header, so ``list_indices`` (and later β's ``ensure_indices`` /
    δ's ``summarize_index_health``) share one implementation instead of each
    re-forking the build-names / check-missing / ``.index()`` sequence.  A
    re-forked copy is how the positional read survived in the first place.

    Args:
        header: The result header — the measured live shape is a list of
            ``(type_code, column_name)`` pairs, e.g. ``[[1, 'label'], ...]``.
        wanted: ``{output_key: column_name}``, e.g. ``{'entity_type': 'entitytype'}``.

    Returns:
        ``{output_key: position}`` for every entry in *wanted*.

    Raises:
        IndexHeaderShapeError: A header entry is not a ``(type, name)`` pair, or
            a required column name is absent.  Both fail closed and name what was
            actually seen (INV-2) rather than letting the caller read a column it
            never verified.
    """
    names: list[object] = []
    for position, entry in enumerate(header or []):
        # A bare str is a Sequence whose [1] is a character, so it must be
        # rejected explicitly -- otherwise a header of ['label', 'properties']
        # would resolve to nonsense column names instead of failing.
        if isinstance(entry, (str, bytes)) or not isinstance(entry, Sequence) or len(entry) < 2:
            raise IndexHeaderShapeError(
                f'CALL db.indexes() header entry at position {position} is '
                f'{entry!r}, expected a (type, name) pair. FalkorDB changed its '
                'result shape; refusing to guess which column is which. '
                f'Header: {header!r}'
            )
        names.append(entry[1])

    missing = [column for column in wanted.values() if column not in names]
    if missing:
        raise IndexHeaderShapeError(
            f'CALL db.indexes() is missing required column(s) {missing}; '
            f'FalkorDB changed its result shape (header={names}). '
            'Refusing to return index records with silently-wrong values.'
        )
    return {key: names.index(column) for key, column in wanted.items()}


INDEX_CATALOG_QUERY = 'CALL db.indexes()'

#: Names the definition columns only, omitting the ``info`` statistics and the
#: ``status`` build state, which move with any write on a live graph.
INDEX_DEFINITION_QUERY = (
    'CALL db.indexes() YIELD label, properties, types, options, language, stopwords, entitytype '
    'RETURN label, properties, types, options, language, stopwords, entitytype '
    'ORDER BY entitytype, label'
)

#: The output keys of a ``list_indices()`` record, mapped to the FalkorDB
#: ``CALL db.indexes()`` column names they are read from.
INDEX_RECORD_COLUMNS: Mapping[str, str] = MappingProxyType({
    'label': 'label',
    'field': 'properties',
    'type': 'types',
    'entity_type': 'entitytype',
    'status': 'status',
})


def index_records_from_rows(header, rows) -> list[dict]:
    """Build ``list_indices()`` records from a ``CALL db.indexes()`` result.

    The single home of the row-to-record build: re-forking it is how the
    positional read survived.  Columns are resolved by name through
    :func:`resolve_header_positions` against :data:`INDEX_RECORD_COLUMNS`.

    Raises:
        IndexHeaderShapeError: The header is malformed or lacks a mapped column.
    """
    positions = resolve_header_positions(header, INDEX_RECORD_COLUMNS)
    return [{key: row[pos] for key, pos in positions.items()} for row in rows or ()]


# --- The ACTUAL side: the records ------------------------------------------

#: The index types the PRD's normal form can represent.  Anything else (VECTOR
#: today) is projected away rather than raised on -- see the module docstring's
#: "why the two sides differ in strictness".
_REPRESENTABLE_INDEX_TYPES = frozenset({'RANGE', 'FULLTEXT'})

#: How each entity type is written in a CREATE INDEX statement: its variable and
#: pattern.  Its keys are the single home of the valid entity types, read by the
#: record reader (:data:`_VALID_ENTITY_TYPES`) and the statement builders alike.
_INDEX_TARGETS: Mapping[str, tuple[str, str]] = MappingProxyType({
    'NODE': ('n', '(n:{label})'),
    'RELATIONSHIP': ('e', '()-[e:{label}]-()'),
})

_VALID_ENTITY_TYPES = frozenset(_INDEX_TARGETS)


class IndexRecordShapeError(ValueError):
    """A ``list_indices()`` record did not have the measured live shape.

    Distinct from :class:`UnparsedIndexStatementError` because the two name
    different problems with different fixes.  An unparsed STATEMENT means
    graphiti changed its syntax (or the wrong provider was passed).  A bad
    RECORD means FalkorDB's ``CALL db.indexes()`` result changed shape, or a
    caller bound its columns wrongly — which is exactly how this was found:
    ``list_indices()`` bound ``entity_type`` to the ``options`` column and
    handed over an ``OrderedDict`` where ``'NODE'``/``'RELATIONSHIP'`` belonged.

    Raised only for genuine SHAPE violations.  An unrepresentable index TYPE is
    not one — that is projected away deliberately (see the module docstring).
    """


def _iter_record_properties(record) -> Iterator[tuple[str, str, str, list[str]]]:
    """Validate ONE ``list_indices()`` record's shape and walk its properties.

    The single home of the record SHAPE contract, shared by both public readers
    (:func:`normalize_index_record` and :func:`vector_index_properties`).  They
    differ only in the per-property PREDICATE they apply to ``raw_types``; every
    guard below is identical for both, and duplicating them let the two copies
    drift — a tightened guard or a corrected message applied to one would silently
    leave the other on the old contract.  That is the same re-forking failure mode
    :func:`resolve_header_positions` exists to end for the header read.

    Guards, in order: ``label`` is a non-empty string, ``entity_type`` is a valid
    one, ``field`` is a non-empty sequence (a bare string degrades to one
    property), and every property in ``field`` has an entry in ``type``.  Each
    refuses rather than projecting to nothing, because a record that reports no
    properties reads as "nothing indexed here" — which under-reports the drift
    diff and leaves vector indices undropped.

    Yields:
        ``(label, entity_type, prop, raw_types)`` per property in ``field`` order,
        with ``raw_types`` always a list (a scalar ``type`` value is wrapped).

    Raises:
        IndexRecordShapeError: on any of the shape violations above.
    """
    label = record.get('label')
    entity_type = record.get('entity_type')

    # `label` is just as bindable to the wrong column as `entity_type` was.
    # Without this, a dict label sails through and the emitted tuple is only
    # rejected later by `normalize_index_records`' set comprehension, as
    # `TypeError: unhashable type: 'dict'` -- a traceback that names neither the
    # record nor the column, from a function that documents raising
    # IndexRecordShapeError.
    if not isinstance(label, str) or not label:
        raise IndexRecordShapeError(
            f'index record has label {label!r}, expected a non-empty string. '
            'CALL db.indexes() changed shape, or the caller bound the wrong '
            'column. '
            f'Record: {record!r}'
        )

    # Catches the options-column mis-binding: an OrderedDict is not a valid
    # entity_type, and tolerating it would yield a set missing every record.
    # The isinstance check is load-bearing, not defensive noise -- the value this
    # is most likely to receive IS a dict (the options column), and a bare
    # `not in frozenset` would raise TypeError: unhashable type instead of the
    # IndexRecordShapeError that names what actually went wrong.  It is also
    # load-bearing DOWNSTREAM: entity_type selects the DROP statement shape, and
    # measured 2026-08-16 the node form against a RELATIONSHIP vector index fails
    # with `no such index` -- a drop that reports success while dropping nothing.
    if not isinstance(entity_type, str) or entity_type not in _VALID_ENTITY_TYPES:
        raise IndexRecordShapeError(
            f'index record for label {label!r} has entity_type {entity_type!r}, '
            f'expected one of {sorted(_VALID_ENTITY_TYPES)}. CALL db.indexes() '
            'changed shape, or the caller bound the wrong column (the options '
            'column is a dict; entitytype is the string one). '
            f'Record: {record!r}'
        )

    fields = record.get('field')
    # A bare str is accepted as a single-element list so a future FalkorDB scalar
    # shape degrades to "one property" rather than silently to zero properties.
    if isinstance(fields, str):
        fields = [fields]
    # Anything else RAISES, including a missing/None field list.  Projecting it
    # to nothing would be strictly worse than the divergence the next block
    # already refuses to tolerate: that one drops ONE property, this drops ALL of
    # them.  The consequence flows straight into both readers -- a fully-provisioned
    # label comes back as entirely missing and β re-creates indices that already
    # exist, and every vector index on the label is left undropped while the
    # caller reports a clean drop.  MEASURED 2026-08-06: the live `properties`
    # column is always a list, even on a graph with zero indices, so tolerating
    # None buys nothing real.
    elif not isinstance(fields, Sequence) or not fields:
        raise IndexRecordShapeError(
            f'index record for label {label!r} has field {fields!r}, expected a '
            'non-empty list of property names (or a single property string). '
            'Refusing to project it to zero properties: that silently reports '
            'every index on this label as missing, and leaves every vector index '
            'on it undropped. '
            f'Record: {record!r}'
        )

    types = record.get('type') or {}

    for prop in fields:
        if prop not in types:
            raise IndexRecordShapeError(
                f'property {prop!r} is listed in the field list of the {label!r} '
                f'index record but has no entry in its type mapping '
                f'({sorted(types)}). Refusing to skip it: a skipped property '
                'silently under-reports what is actually indexed, and can leave a '
                'vector index in place while the caller reports a clean drop. '
                f'Record: {record!r}'
            )
        raw_types = types[prop]
        if isinstance(raw_types, str):
            raw_types = [raw_types]
        yield label, entity_type, prop, raw_types


def normalize_index_record(record) -> list[IndexSpec]:
    """Project one ``list_indices()`` record onto the normal form.

    Fan-out is driven by the record's ``field`` list (the authoritative property
    membership), with each property's index types read from the ``type`` mapping.
    Driving it off ``type.keys()`` instead would silently under-report if the two
    ever disagreed — the same class of silent-omission bug this module exists to
    catch.  Measured live 2026-08-06, the two are keyed identically today;
    :func:`_iter_record_properties` — which owns the shape guards shared with
    :func:`vector_index_properties` — makes any future divergence loud.

    Because FalkorDB merges every index on a label into ONE record, emission is
    one spec per (property, index_type) pair: an ``Entity`` record carrying
    ``name: ['RANGE', 'FULLTEXT']`` correctly yields both tuples.

    Args:
        record: A mapping with ``label``, ``entity_type``, ``field`` and ``type``
            keys, as returned by ``GraphitiBackend.list_indices()``.

    Returns:
        One spec per (property, representable index type) pair.  May legitimately
        be empty — e.g. a VECTOR-only record.

    Raises:
        IndexRecordShapeError: ``label`` is not a non-empty string,
            ``entity_type`` is not ``'NODE'``/``'RELATIONSHIP'``, ``field`` is
            neither a string nor a non-empty list, or a property in ``field``
            has no entry in ``type``.
    """
    specs: list[IndexSpec] = []
    for label, entity_type, prop, raw_types in _iter_record_properties(record):
        for index_type in raw_types:
            # Unrepresentable types (VECTOR) are projected away, NOT raised on.
            if index_type in _REPRESENTABLE_INDEX_TYPES:
                specs.append((label, entity_type, prop, index_type))
    return specs


def vector_index_properties(record) -> list[str]:
    """Return the properties of ONE ``list_indices()`` record carrying a VECTOR index.

    The structural twin of :func:`normalize_index_record`, and deliberately a
    SEPARATE function rather than a flag on it.  That one PROJECTS VECTOR AWAY by
    design — ``_REPRESENTABLE_INDEX_TYPES = {'RANGE', 'FULLTEXT'}`` — because
    VECTOR is unrepresentable in the PRD normal form and raising on it would make
    the drift detector a false-alarm generator on every real graph.  A function
    whose defining behaviour is discarding VECTOR can never be the VECTOR
    detector, so the detector lives here.

    Selection is ``'VECTOR' in raw_types`` — MEMBERSHIP, never ``== 'VECTOR'``
    and never list equality.  MEASURED 2026-08-16 on throwaway graph
    ``_impl3769_probe``: one property can carry BOTH types (``{name: ['RANGE',
    'VECTOR']}``), and ``DROP VECTOR INDEX`` surgically removes only the VECTOR
    half, leaving ``{name: ['RANGE']}``.  An ``== ['VECTOR']`` predicate would
    silently skip exactly those mixed properties.

    Shape validation and the ``field``-driven fan-out are shared with
    :func:`normalize_index_record` via :func:`_iter_record_properties`; only the
    per-property predicate differs.  It replaced task 3769's defect, a record-level
    ``type == 'VECTOR'`` compare against the ``types`` dict that never matched.

    Args:
        record: A mapping with ``label``, ``entity_type``, ``field`` and ``type``
            keys, as returned by ``GraphitiBackend.list_indices()``.  Note that
            FalkorDB MERGES every index on a label into ONE record, so a single
            record routinely carries a mix of VECTOR and RANGE properties.

    Returns:
        The subset of ``field``, in ``field`` order, whose ``type`` entry contains
        ``'VECTOR'``.  Legitimately empty for a RANGE/FULLTEXT-only record.

    Raises:
        IndexRecordShapeError: ``label`` is not a non-empty string,
            ``entity_type`` is not ``'NODE'``/``'RELATIONSHIP'``, ``field`` is
            neither a string nor a non-empty list, or a property in ``field`` has
            no entry in ``type``.
    """
    return [
        prop
        for _label, _entity_type, prop, raw_types in _iter_record_properties(record)
        if 'VECTOR' in raw_types
    ]


#: The one status value that means an index is SERVING.  MEASURED live: the
#: not-ready value is ``'[Indexing] N/M: UNDER CONSTRUCTION'`` — an N/M progress
#: counter that VARIES read to read.  Readiness is therefore tested on the READY
#: side, by exact equality with this sentinel, and NEVER as a substring test on
#: the not-ready side: a not-ready-side predicate would have to anticipate every
#: status string FalkorDB might ever emit and would read an unrecognised future
#: one as ready — failing open on precisely the case the barrier exists for.
INDEX_STATUS_OPERATIONAL = 'OPERATIONAL'


class IndexCatalogUnsettledError(RuntimeError):
    """The FalkorDB index catalog did not settle within a caller's budget.

    Raised by :func:`await_index_catalog_settled` when a record is still not
    ``OPERATIONAL`` once its settle budget expires, on behalf of its callers:
    the scratch seed (``scripts/seed_scratch_reference_graph.py``), which
    catches it, and ``scripts/falkordb_soak_shapes.py``.  Failing closed is the
    point: an under-construction read misreports which indices a graph carries,
    and acting on an index state that was never determined is the
    silent-fail-soft class ``ensure_indices`` likewise refuses for provisioning
    (INV-4).

    A DISTINCT type, mirroring the ``IndexHeaderError``-vs-timeout split
    ``tests/_fm_falkor_live`` makes: "the catalog never settled" and "an index
    statement was rejected" call for different operator actions.  NOT a
    :class:`TimeoutError`, which is an :class:`OSError` subclass on py3.11+ and
    would be swept up by network/driver error handlers.  NOT a
    :class:`ValueError`, so a handler scoped to the :class:`IndexHeaderShapeError`
    / :class:`IndexRecordShapeError` family — a SHAPE surprise, not a timing
    one — never catches it.
    """


def unsettled_index_statuses(records) -> list[tuple[object, object]]:
    """Return the ``(label, status)`` of every record that is not yet OPERATIONAL.

    The pure predicate behind the settle barrier
    :func:`await_index_catalog_settled`, which the scratch seed and the soak
    shapes script put in front of a catalog read; the soak census and the index
    activation probe also read it directly.  The window it detects (task 4777,
    MEASURED against FalkorDB module v41800): an index statement on a label
    whose merged index carries other fields makes FalkorDB build a
    REPLACEMENT index, and until that build finishes one ``CALL db.indexes()``
    returns the new row at ``'[Indexing] N/M: UNDER CONSTRUCTION'`` beside the
    stale row at ``'OPERATIONAL'``.  After a ``DROP VECTOR INDEX`` the stale row
    still advertised the dropped property, for ~4 ms on a 1-node graph and
    0.21-0.75 s at 50k nodes.  An empty result means the catalog is SETTLED and
    safe to act on.

    An EMPTY catalog counts as SETTLED.  This diverges DELIBERATELY from
    ``tests/_fm_falkor_live.await_index_operational``, which treats an empty
    ``result_set`` as NOT ready.  That is correct for its callers — a fixture
    that just issued CREATE and sees nothing is looking at a create that has not
    registered — and wrong here, because an index-free graph is a legitimate
    production steady state, and a barrier on one must return immediately rather
    than block the full budget and then raise :class:`IndexCatalogUnsettledError`
    about a graph that was never in trouble.  That divergence is why the two do
    not share a predicate.

    A record with NO ``'status'`` key RAISES rather than counting as unsettled:
    a missing key means ``list_indices`` stopped resolving the column, and
    reporting a shape change as a settle timeout would misdiagnose it.  A status
    that is present but is anything other than :data:`INDEX_STATUS_OPERATIONAL`
    — an unrecognised string, ``None``, a non-string — is reported as unsettled
    with its value exactly as found: an unrecognised status must never read as
    ready.

    Deliberately NOT routed through :func:`_iter_record_properties`: that walks
    per-PROPERTY and this is a per-RECORD predicate, so reusing it would fan one
    row out per property and re-report the same status N times.

    Args:
        records: ``GraphitiBackend.list_indices()`` records, each a mapping with
            at least ``label`` and ``status``.

    Returns:
        ``(label, status)`` for every not-``OPERATIONAL`` record, in record
        order, each value as the record carried it — so neither is guaranteed
        to be a string.  Empty when the catalog is settled, including when it
        is empty.

    Raises:
        IndexRecordShapeError: A record carries no ``'status'`` key.
    """
    unsettled: list[tuple[object, object]] = []
    for record in records:
        if 'status' not in record:
            raise IndexRecordShapeError(
                f'CALL db.indexes() record for label '
                f'{record.get("label")!r} has no \'status\' key, so its '
                'readiness cannot be determined. list_indices() must resolve '
                'the status column; refusing to treat an undetermined index '
                f'state as settled. Record: {record!r}'
            )
        status = record['status']
        if status != INDEX_STATUS_OPERATIONAL:
            unsettled.append((record.get('label'), status))
    return unsettled


def normalize_index_records(records) -> set[IndexSpec]:
    """Union :func:`normalize_index_record` over an iterable of records.

    Returns a set so the caller can diff it directly against
    :func:`expected_index_set`; duplicates arriving from two records collapse.
    """
    return {spec for record in records for spec in normalize_index_record(record)}


# --- The ACTUAL side: reading and settling a graph's catalog ---------------


async def read_index_records(graph) -> list[dict]:
    """Read *graph*'s ``CALL db.indexes()`` catalog as ``list_indices()`` records.

    The read uses ``GRAPH.RO_QUERY``: FalkorDB accepts this stored-procedure
    call on the read-only path, validated live in
    ``tests/test_list_indices_integration.py``.
    """
    result = await graph.ro_query(INDEX_CATALOG_QUERY)
    return index_records_from_rows(result.header, result.result_set)


async def await_index_catalog_settled(
    read_catalog: Callable[[], Awaitable[list[dict]]],
    *,
    graph_name: str,
    timeout_s: float,
    interval: float = 0.05,
) -> list[dict]:
    """Poll *read_catalog* until every record is OPERATIONAL, and return that read.

    It RETURNS the certified records so the caller acts on the very read the
    barrier validated; settling and then re-reading would leave a gap in which
    another process's drop could open a new window.  The deadline is checked
    BEFORE each sleep, so a settled catalog costs one read and no wait.  An
    empty catalog counts as settled (see :func:`unsettled_index_statuses`).

    *read_catalog* is injected rather than a graph, so a caller chooses its
    catalog reader; the scratch seed and the soak shapes script pass
    :func:`read_index_records` bound to their graph.  *graph_name* only names
    the graph in the timeout message.

    There is no ``try``/``except``: a driver error, an absent graph (measured:
    ``Invalid graph operation on empty key``) or a shape error propagates
    untouched rather than becoming a full-budget block and a misleading timeout.

    Raises:
        IndexCatalogUnsettledError: Records were still not ``OPERATIONAL`` when
            *timeout_s* expired.
        IndexRecordShapeError: A record carried no ``status`` key.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        records = await read_catalog()
        unsettled = unsettled_index_statuses(records)
        if not unsettled:
            return records
        if time.monotonic() >= deadline:
            raise IndexCatalogUnsettledError(
                f'FalkorDB index catalog for graph {graph_name!r} did not '
                f'settle within {timeout_s}s; still not OPERATIONAL: '
                f'{unsettled!r}. Refusing to act on an index state that was '
                'never determined.'
            )
        await asyncio.sleep(interval)


# --- Which graphs may be provisioned at all (task 10125, FalkorDB#3348) -----
#
# Not part of the planner below: this decides whether a graph may be provisioned
# at all, before any spec is compared or any statement planned.


class StopwordGraphNameError(ValueError):
    """A graph whose name is a FalkorDB stopword was refused index provisioning."""

    def __init__(self, group_id: str) -> None:
        self.group_id = group_id
        super().__init__(
            f'Graph {group_id!r} is named after a FalkorDB stopword. Graphiti\'s '
            'node fulltext indices carry FalkorDB\'s stopword list, and a group_id '
            'IN-list read on such a graph segfaults FalkorDB 4.18.0, taking the '
            'server down for every project (FalkorDB#3348). The graph is refused '
            'rather than provisioned; rename the project. See '
            'plans/falkordb-stopword-in-list-audit.md.'
        )


def reject_stopword_graph_name(group_id: str) -> None:
    """Raise :class:`StopwordGraphNameError` if *group_id* is a stopword, case-insensitively as RediSearch matches."""
    if group_id.lower() in STOPWORDS:
        raise StopwordGraphNameError(group_id)


# --- β: the PURE provisioning planner (task 3707) --------------------------
#
# Everything below is zero-I/O by construction: it turns a set of MISSING specs
# into the statements that would create them.  Issuing those statements is
# GraphitiBackend.ensure_indices' job, and the split is what lets the "never the
# upstream composite" guarantee be a unit test.


@dataclass(frozen=True)
class IndexProvisionResult:
    """What one :meth:`GraphitiBackend.ensure_indices` run actually did.

    The PRD contract names four fields; ``statements`` is a fifth, added because
    two obligations need it and neither is served by the other four.  Boundary
    test 1 asserts that no COMPOSITE statement appears in the issued-statement
    log, and D7 requires the WARNING to name each failed STATEMENT — which cannot
    be reconstructed from an ``IndexSpec``, since one fulltext statement covers
    several specs and its form depends on what the label already carries.
    Carrying it is also straight INV-2: emit the facts the caller actually has.

    Invariants, all exact rather than approximate:

    * ``created`` ⊆ ``missing`` — a statement is paired with only the specs it was
      issued FOR.
    * ``len(created) + len(failed) == len(missing)`` — every missing spec ends up
      in exactly one of the two.
    * ``already_present + len(missing) == expected_total``.

    Accounting is PER-SPEC on both sides, not per-statement: that is what makes
    ``len(created) == expected_total`` a clean equality on a virgin graph
    (measured: 38 specs from 30 statements, because the 4 fulltext statements
    cover 12 specs between them).

    LOAD-BEARING (INV-6): a spec landing in ``created`` means its CREATE was
    ACCEPTED, **not** that the index is serving.  ``CREATE`` returns in 0.5-2.0 ms
    while the index reaches ``OPERATIONAL`` up to 594.5 ms later.  Nothing here
    waits for that, deliberately — establishing serving is task ε's canary, and a
    barrier added inside provisioning would be an easy, plausible-looking "fix"
    for a flaky downstream test that quietly changes this contract.

    The three sequence fields are TUPLES, not lists, and that pairs with
    ``frozen=True`` rather than decorating it.  ``frozen`` only blocks attribute
    REBINDING: with ``list`` fields ``result.created.append(...)`` mutates a
    value object that advertises itself as immutable, and the generated
    ``__hash__`` raises ``TypeError: unhashable type: 'list'`` the first time a
    downstream consumer puts a result in a set or dict.  δ and ε hold onto these
    records as an audit trail, so the immutability has to actually hold.
    """

    created: tuple[IndexSpec, ...]
    already_present: int
    failed: tuple[tuple[IndexSpec, str], ...]
    expected_total: int
    statements: tuple[str, ...]

    @property
    def changed(self) -> bool:
        """Whether this run did anything worth logging (D7's INFO-on-change key).

        A FAILURE counts as changed on purpose: a run that tried and could not
        provision must never be indistinguishable from a run that found nothing
        to do.
        """
        return bool(self.created or self.failed)


def _index_target(spec: IndexSpec, builder: str) -> tuple[str, str]:
    """``(variable, pattern)`` for *spec*'s label, for the statement *builder* is writing."""
    label, entity_type, _field, _index_type = spec
    if entity_type not in _INDEX_TARGETS:
        raise ValueError(
            f'{builder}() got entity_type {entity_type!r} for {spec!r}, '
            f'expected one of {sorted(_VALID_ENTITY_TYPES)}. Refusing to guess the '
            'statement shape: a wrong guess creates an index on the wrong thing, '
            'which the diff then reports as permanently missing.'
        )
    var, pattern = _INDEX_TARGETS[entity_type]
    return var, pattern.format(label=label)


def range_create_statement(spec: IndexSpec) -> str:
    """Build the D1 PER-PROPERTY range CREATE statement for one spec.

    Deliberately single-property.  The upstream composite form is rejected
    wholesale when ANY listed property is already indexed (measured:
    ``Attribute 'uuid' is already indexed``), and ``falkordb_driver.py``'s
    ``execute_query`` swallows that rejection — so a 4-property statement loses
    all 4 properties silently, and the 7-property ``RELATES_TO`` one loses all 7.
    One property per statement degrades one property at a time and converges to
    an identical index state (measured).

    No ``IF NOT EXISTS`` is emitted: it is a FalkorDB **syntax error**, not a
    missing nicety.  Idempotence comes from the caller diffing first
    (:func:`plan_index_statements` over ``expected - actual``), never from a
    tolerated re-create.

    Args:
        spec: A RANGE :data:`IndexSpec`.

    Returns:
        A statement that :func:`parse_index_statement` round-trips back to
        exactly ``[spec]`` — pinned per-spec over the whole expected set, so this
        form cannot drift away from α's parser.

    Raises:
        ValueError: *spec* is not a RANGE index (fulltext is built per label by
            :func:`fulltext_create_statement`), or its entity type is unknown.
    """
    label, entity_type, prop, index_type = spec
    if index_type != 'RANGE':
        raise ValueError(
            f'range_create_statement() got index_type {index_type!r} for {spec!r}, '
            'but only RANGE is built here. FULLTEXT statements are built per '
            'label by fulltext_create_statement().'
        )
    var, pattern = _index_target(spec, 'range_create_statement')
    return f'CREATE INDEX FOR {pattern} ON ({var}.{prop})'


_STOPWORD_RE = re.compile(r'\w+')


def fulltext_create_statement(specs: Sequence[IndexSpec], *, stopwords: Sequence[str]) -> str:
    """Build one ``CREATE FULLTEXT INDEX`` over *specs*: FULLTEXT specs of one label, in the order given.

    A non-empty *stopwords* adds ``OPTIONS {stopwords: [...]}``.  Without it
    FalkorDB applies no stopwords at all, and a label takes its list only from
    the statement that creates its first fulltext property (measured on 4.18
    and 6.2.1, PRD ``plans/falkordb-replica-route-resoak-prd.md`` D5).  Each
    stopword must be one word of letters, digits or underscores, so it needs no
    escaping inside its quotes and the statement round-trips through
    :func:`parse_index_statement`.

    Raises:
        ValueError: *specs* is empty, spans more than one label, holds a
            non-FULLTEXT spec or an unknown entity type, *stopwords* is a bare
            string, or a stopword is not a single word.
    """
    targets = {(label, entity_type, index_type) for label, entity_type, _field, index_type in specs}
    if len(targets) != 1 or next(iter(targets))[2] != 'FULLTEXT':
        raise ValueError(
            'fulltext_create_statement() needs FULLTEXT specs of exactly one '
            f'label, got {list(specs)!r}'
        )
    # A str is a Sequence[str] of its characters: 'the' would pass the word
    # check one letter at a time and write OPTIONS {stopwords: ['t', 'h', 'e']}.
    if isinstance(stopwords, str):
        raise ValueError(
            f'fulltext_create_statement() got stopwords {stopwords!r}, a bare '
            'string; pass a sequence of words, e.g. [word] or ().'
        )
    not_words = [word for word in stopwords if not _STOPWORD_RE.fullmatch(word)]
    if not_words:
        raise ValueError(
            f'fulltext_create_statement() got stopwords {not_words!r} that are not '
            'single words; they cannot be written into the OPTIONS list unescaped.'
        )
    var, pattern = _index_target(specs[0], 'fulltext_create_statement')
    props = ', '.join(f'{var}.{field}' for _label, _entity_type, field, _index_type in specs)
    statement = f'CREATE FULLTEXT INDEX FOR {pattern} ON ({props})'
    if stopwords:
        words = ', '.join(f"'{word}'" for word in stopwords)
        statement += f' OPTIONS {{stopwords: [{words}]}}'
    return statement


def plan_index_statements(
    missing: set[IndexSpec],
) -> list[tuple[str, tuple[IndexSpec, ...]]]:
    """Turn a diff into the statements that would close it, each with what it covers.

    FULLTEXT comes first, one statement per label graphiti indexes, over that
    label's MISSING properties in graphiti's order
    (:func:`fulltext_create_statement`):

    * A NODE label whose whole fulltext set is missing gets graphiti's
      ``STOPWORDS`` as ``OPTIONS``: without them FalkorDB applies none.
    * Any other label gets a bare statement over its missing properties only.
      On a label that already has fulltext properties every whole-label form
      is refused (``already indexed``, ``Can not override index
      configuration``), and the bare one keeps the label's stopwords
      (measured, PRD D5).  Relationship labels never get a list: graphiti's own
      edge statement carries none.

    "Whole set missing" stands in for "no fulltext index yet", because the
    caller plans ``expected - actual``.  The two differ only on a label whose
    fulltext properties are all outside the expected set; there the OPTIONS
    statement is refused, and lands in ``failed`` at WARNING rather than
    silently.

    RANGE comes second, synthesized per-property (:func:`range_create_statement`),
    never as upstream's composite, which is rejected wholesale when any listed
    property is already indexed, and that rejection is swallowed by
    ``falkordb_driver.py``'s ``execute_query``.  The order matters on 6.2.1,
    where a node label's stopwords applied only when its fulltext index came
    before its range index; on 4.18 it makes no difference.

    Each statement is paired with exactly the missing specs it creates, so
    :class:`IndexProvisionResult`'s ``len(created) + len(failed) ==
    len(missing)`` holds.

    Args:
        missing: ``expected_index_set() - normalize_index_records(list_indices())``.

    Returns:
        ``[(statement, specs_covered), ...]`` in a deterministic order (fulltext
        in graphiti's label order, then RANGE sorted), so the issued-statement
        log is stable and diffable across runs.  Empty when nothing is missing:
        idempotence is structural here, not a tolerated re-create (D2).
    """
    plan: list[tuple[str, tuple[IndexSpec, ...]]] = []

    for upstream in get_fulltext_indices(GraphProvider.FALKORDB):
        label_specs = parse_index_statement(upstream)
        covered = [spec for spec in label_specs if spec in missing]
        if covered:
            stopwords = _fulltext_stopwords(label_specs, covered)
            plan.append((fulltext_create_statement(covered, stopwords=stopwords), tuple(sorted(covered))))

    for spec in sorted(s for s in missing if s[3] == 'RANGE'):
        plan.append((range_create_statement(spec), (spec,)))

    return plan


def _fulltext_stopwords(label_specs: Sequence[IndexSpec], covered: Sequence[IndexSpec]) -> Sequence[str]:
    """graphiti's stopword list when a NODE label gets its whole fulltext set; none otherwise."""
    whole_label = len(covered) == len(label_specs)
    return STOPWORDS if whole_label and label_specs[0][1] == 'NODE' else ()
