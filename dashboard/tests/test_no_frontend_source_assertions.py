"""No dashboard test reads frontend source text (S22 C6, decision D14).

A Python test that slices a ``.js``/``.jsx`` file's text pins how the script is
spelled, not what it does. A frontend test renders the component instead,
through the jsdom harness ``dashboard/tests/js/dom_harness.mjs::buildDashboardWindow``
in a ``dashboard/tests/js/*.test.mjs`` file, and asserts on the DOM and the
classic scripts' public globals.

The guard measures every ``dashboard/tests`` Python module that names a
source-text helper or reads a ``static/redux`` ``.js``/``.jsx`` file, and
compares that set with ``source_text_exemptions.py``: owned debt, each module
owned by the conversion task that renders it, and a list that only shrinks.
"""

from __future__ import annotations

import textwrap

import pytest

_REDUX = "REDUX = Path(__file__).resolve().parents[1] / 'src' / 'dashboard' / 'static' / 'redux'\n"
_FIXTURES = frozenset({'app_jsx_body'})


def _offences(source: str) -> tuple[Offence, ...]:
    return offences(textwrap.dedent(source), fixtures=_FIXTURES)


@pytest.mark.parametrize(
    'source',
    [
        pytest.param('from _jsx_source_helpers import extract_function_body\n', id='helper-import-from'),
        pytest.param('import _app_jsx_source\n', id='helper-module-import'),
        pytest.param('from _lock_chip_matrix import heatmap_cell_and_chip\n', id='lock-chip-matrix'),
        pytest.param('def test_x(app_jsx_body):\n    ...\n', id='fixture-parameter'),
        pytest.param("request.getfixturevalue('app_jsx_body')\n", id='fixture-by-name'),
    ],
)
def test_naming_a_source_text_helper_offends(source: str) -> None:
    assert Clause.HELPER in {offence.clause for offence in _offences(source)}


@pytest.mark.parametrize(
    'source',
    [
        pytest.param(_REDUX + "(REDUX / 'tabs.jsx').read_text()\n", id='read-text'),
        pytest.param(_REDUX + "open(REDUX / 'data.js')\n", id='open-builtin'),
        pytest.param(
            _REDUX + "[p.read_text() for p in sorted(REDUX.glob('*.jsx'))]\n",
            id='glob-comprehension',
        ),
        pytest.param("client.get('/static/redux/tabs.jsx').text\n", id='served-text'),
        pytest.param(
            """
            def test_x(client):
                resp = client.get('/static/redux/tabs.jsx')
                body = resp.text
            """,
            id='served-text-through-a-name',
        ),
        pytest.param("client.get(f'/static/redux/{name}').text\n", id='served-f-string'),
        pytest.param(
            _REDUX
            + textwrap.dedent(
                """
                def _src(path):
                    return path.read_text()


                _src(REDUX / 'tabs.jsx')
                """
            ),
            id='read-through-a-parameter',
        ),
        pytest.param(
            """
            def test_x(client):
                for path in scripts_of(client.get('/static/redux/index.html').text):
                    served = client.get(path).text
            """,
            id='served-scripts-listed-by-index-html',
        ),
    ],
)
def test_reading_a_frontend_script_offends(source: str) -> None:
    assert Clause.READ in {offence.clause for offence in _offences(source)}


@pytest.mark.parametrize(
    'source',
    [
        pytest.param(
            "assert client.get('/static/redux/tabs.jsx').status_code == 200\n",
            id='status-code-only',
        ),
        pytest.param("client.get('/static/redux/styles.css').text\n", id='stylesheet'),
        pytest.param("client.get('/static/redux/index.html').text\n", id='index-html'),
        pytest.param("(tmp_path / 'app.jsx').read_text()\n", id='tmp-tree-jsx'),
        pytest.param(
            'from _jsx_source_helpers import ScriptTagCollector, assert_script_loads_before\n',
            id='index-html-script-tag-helpers',
        ),
        pytest.param('from _dashboard_helpers import node_path\n', id='runtime-helpers'),
        pytest.param(
            '''
            """Uses extract_function_body on static/redux/tabs.jsx."""
            x = 1  # extract_function_body(static/redux/tabs.jsx)
            ''',
            id='prose',
        ),
        pytest.param('def test_x(index_html_body):\n    ...\n', id='html-fixture'),
        pytest.param(
            _REDUX + "subprocess.run([node, str(REDUX / 'tabs.jsx')])\n",
            id='executes-the-script-by-path',
        ),
    ],
)
def test_html_checks_prose_and_execution_do_not_offend(source: str) -> None:
    assert _offences(source) == ()


def test_served_script_fixtures_are_the_conftest_fixtures_returning_script_text() -> None:
    conftest = textwrap.dedent(
        """
        @pytest.fixture(scope='module')
        def app_jsx_body(_client):
            return _client.get('/static/redux/app.jsx').text


        @pytest.fixture(scope='module')
        def index_html_body(_client):
            return _client.get('/static/redux/index.html').text
        """
    )
    assert served_script_fixtures(conftest) == frozenset({'app_jsx_body'})


def test_a_helper_offence_names_its_line_and_the_imported_name() -> None:
    source = 'import os\n\nfrom _jsx_source_helpers import extract_function_body\n'
    (offence,) = _offences(source)
    assert offence.line == 3
    assert offence.clause is Clause.HELPER
    assert 'extract_function_body' in offence.detail
