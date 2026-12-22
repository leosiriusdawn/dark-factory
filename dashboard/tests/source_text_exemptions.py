"""The dashboard tests still allowed to read frontend source text (S22 C6).

``test_no_frontend_source_assertions.py`` fails on any dashboard/tests Python
module that names a source-text helper or reads a static/redux ``.js``/``.jsx``
file, unless the module is listed here. Each entry is owned debt: the
conversion task that owns it renders the module's checks through
``dashboard/tests/js/dom_harness.mjs`` and then deletes the module's key from
``_LISTED`` and its disposition together. Nothing is ever added to this list.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from shared.governed_exceptions import Debt, GovernedList, TaskRef, governed_exceptions

_LISTED: tuple[str, ...] = ()

SOURCE_TEXT_EXEMPTIONS = governed_exceptions(
    'dashboard.tests.source_text_exemptions.EXEMPT',
    'A dashboard/tests Python module that reads frontend source text (it names a source-text '
    'helper or reads a static/redux .js/.jsx file), kept only until the conversion task that '
    'owns it renders it through the jsdom harness, dashboard/tests/js/dom_harness.mjs.',
    _LISTED,
    dispositions={},
)


def owned_by_tasks(governed: GovernedList) -> Mapping[str, TaskRef]:
    """Each key of *governed* mapped to the task that owns it.

    Raises:
        ValueError: a key's disposition is not debt owned by a task. A Policy or a
            ticket owns no conversion, so C6 refuses both.
    """
    owners: dict[str, TaskRef] = {}
    for key in governed.keys:
        disposition = governed.disposition_for(key)
        if not (isinstance(disposition, Debt) and isinstance(disposition.owner, TaskRef)):
            raise ValueError(
                f'{governed.list_id}: {key!r} has the disposition {disposition!r}, but every '
                'S22 C6 entry is owned by a conversion task, so it must be Debt(TaskRef(<task id>)).'
            )
        owners[key] = disposition.owner
    return MappingProxyType(owners)


EXEMPT: Mapping[str, TaskRef] = owned_by_tasks(SOURCE_TEXT_EXEMPTIONS)
