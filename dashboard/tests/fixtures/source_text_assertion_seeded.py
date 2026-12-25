"""A seeded C6 violator: test_no_frontend_source_assertions.py must flag it, and nothing collects or imports it."""

from pathlib import Path

from _jsx_source_helpers import extract_function_body

TABS_JSX = Path(__file__).resolve().parents[2] / 'src' / 'dashboard' / 'static' / 'redux' / 'tabs.jsx'


def tasks_tab_body() -> str:
    return extract_function_body(TABS_JSX.read_text(), 'TasksTab')
