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

_LISTED: tuple[str, ...] = (
    # task 9879 (π1 Tasks tab)
    'test_tab_staleness_indicator.py',
    'test_tab_tasks_focus_header.py',
    'test_tab_tasks_layout_memo.py',
    'test_tab_tasks_module_locks.py',
    'test_tab_tasks_prose.py',
    'test_tab_tasks_runtime.py',
    'test_tab_tasks_status_counts.py',
    'test_tab_tasks_terminal_window.py',
    # task 9881 (π2 Overview, Orchestrators, app chrome)
    'test_app_chrome_census.py',
    'test_tab_orchestrators.py',
    'test_tab_overview.py',
    # task 9884 (π3 burndown and charts)
    'test_census_tone_bindings.py',
    'test_charts_axis_labels.py',
    'test_charts_consumer_bindings.py',
    'test_charts_null_samples.py',
    'test_tab_burndown.py',
    # task 9885 (π4 memory)
    'test_tab_memory.py',
    'test_tab_memory_evals.py',
    # task 9886 (π5 escalations and analytics)
    'test_esc_flow_diagram.py',
    'test_persisted_state_consumers.py',
    'test_resolver_tier_vocabulary_mirror.py',
    'test_tab_escalation_analytics.py',
    'test_tab_escalations.py',
    # task 9887 (π6 scheduler, recon, curator, merge)
    'test_boundary_js.py',
    'test_chip_list_hooks.py',
    'test_lock_chip_state.py',
    'test_park_entry_label.py',
    'test_tab_curator.py',
    'test_tab_merge_queue.py',
    'test_tab_recon.py',
    'test_tab_scheduler.py',
    # task 9889 (π8 the helper layer)
    '_app_jsx_source.py',
    '_jsx_source_helpers.py',
    '_lock_chip_matrix.py',
    'conftest.py',
    'test_datum_access_paths.py',
    'test_index_html.py',
    'test_jsx_source_helpers.py',
)

SOURCE_TEXT_EXEMPTIONS = governed_exceptions(
    'dashboard.tests.source_text_exemptions.EXEMPT',
    'A dashboard/tests Python module that reads frontend source text (it names a source-text '
    'helper or reads a static/redux .js/.jsx file), kept only until the conversion task that '
    'owns it renders it through the jsdom harness, dashboard/tests/js/dom_harness.mjs.',
    _LISTED,
    dispositions={
        'test_tab_staleness_indicator.py': Debt(TaskRef(9879)),
        'test_tab_tasks_focus_header.py': Debt(TaskRef(9879)),
        'test_tab_tasks_layout_memo.py': Debt(TaskRef(9879)),
        'test_tab_tasks_module_locks.py': Debt(TaskRef(9879)),
        'test_tab_tasks_prose.py': Debt(TaskRef(9879)),
        'test_tab_tasks_runtime.py': Debt(TaskRef(9879)),
        'test_tab_tasks_status_counts.py': Debt(TaskRef(9879)),
        'test_tab_tasks_terminal_window.py': Debt(TaskRef(9879)),
        'test_app_chrome_census.py': Debt(TaskRef(9881)),
        'test_tab_orchestrators.py': Debt(TaskRef(9881)),
        'test_tab_overview.py': Debt(TaskRef(9881)),
        'test_census_tone_bindings.py': Debt(TaskRef(9884)),
        'test_charts_axis_labels.py': Debt(TaskRef(9884)),
        'test_charts_consumer_bindings.py': Debt(TaskRef(9884)),
        'test_charts_null_samples.py': Debt(TaskRef(9884)),
        'test_tab_burndown.py': Debt(TaskRef(9884)),
        'test_tab_memory.py': Debt(TaskRef(9885)),
        'test_tab_memory_evals.py': Debt(TaskRef(9885)),
        'test_esc_flow_diagram.py': Debt(TaskRef(9886)),
        'test_persisted_state_consumers.py': Debt(TaskRef(9886)),
        'test_resolver_tier_vocabulary_mirror.py': Debt(TaskRef(9886)),
        'test_tab_escalation_analytics.py': Debt(TaskRef(9886)),
        'test_tab_escalations.py': Debt(TaskRef(9886)),
        'test_boundary_js.py': Debt(TaskRef(9887)),
        'test_chip_list_hooks.py': Debt(TaskRef(9887)),
        'test_lock_chip_state.py': Debt(TaskRef(9887)),
        'test_park_entry_label.py': Debt(TaskRef(9887)),
        'test_tab_curator.py': Debt(TaskRef(9887)),
        'test_tab_merge_queue.py': Debt(TaskRef(9887)),
        'test_tab_recon.py': Debt(TaskRef(9887)),
        'test_tab_scheduler.py': Debt(TaskRef(9887)),
        '_app_jsx_source.py': Debt(TaskRef(9889)),
        '_jsx_source_helpers.py': Debt(TaskRef(9889)),
        '_lock_chip_matrix.py': Debt(TaskRef(9889)),
        'conftest.py': Debt(TaskRef(9889)),
        'test_datum_access_paths.py': Debt(TaskRef(9889)),
        'test_index_html.py': Debt(TaskRef(9889)),
        'test_jsx_source_helpers.py': Debt(TaskRef(9889)),
    },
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
