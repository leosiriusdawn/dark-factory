"""The stable node-ID guard, end to end through in-process inner sessions (task 4609).

Each inner session arms ``df_pytest_stable_ids`` from its own conftest, as a
test root does. A node ID that carries an address-bearing repr differs in every
collecting process, and pytest-xdist aborts the whole session on any such
difference; in a serial run the same defect is invisible.

Every parametrized case below names its own id: an address-bearing default id
here would trip the very guard this module tests once the outer session arms it.
"""

from __future__ import annotations

import pytest

from df_pytest_stable_ids import process_varying_fragment

pytestmark = pytest.mark.medium

_ARMING_CONFTEST = (
    'from df_pytest_stable_ids import arm_stable_node_id_guard\n'
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    arm_stable_node_id_guard(config)\n'
)
_INI = '[pytest]\nasyncio_default_fixture_loop_scope = function\n'

_STABLE_SIBLING = 'def test_stable():\n    pass\n'


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    pytester.makeconftest(_ARMING_CONFTEST)
    pytester.makeini(_INI)
    return pytester


def _module(*body: str) -> str:
    return 'import unittest.mock\n\nimport pytest\n\n\n' + '\n\n'.join(body) + '\n'


class TestAnAddressBearingIdFailsItsItem:
    @pytest.mark.parametrize(('values', 'ids', 'node_prefix', 'fragment'), [
        pytest.param('[object()]', 'repr', 'test_param[<object object at 0x', 'at 0x', id='object-repr'),
        pytest.param('[lambda: None]', 'str', 'test_param[<function <lambda> at 0x', 'at 0x', id='lambda-str'),
        pytest.param('[unittest.mock.MagicMock()]', 'repr', "test_param[<MagicMock id='", "id='", id='mock-repr'),
    ])
    def test_the_offender_fails_and_its_sibling_passes(
        self, inner: pytest.Pytester, values: str, ids: str, node_prefix: str, fragment: str,
    ) -> None:
        inner.makepyfile(test_inner=_module(
            f'@pytest.mark.parametrize("value", {values}, ids={ids})\n'
            'def test_param(value):\n    pass\n',
            _STABLE_SIBLING,
        ))

        result = inner.runpytest_inprocess()

        # A failure at setup reports as an error, as the cost-class gate refusal does.
        result.assert_outcomes(passed=1, errors=1)
        out = result.stdout.str()
        assert f'test_inner.py::{node_prefix}' in out, out
        assert fragment in out, out
        assert "pytest.param(value, id='...')" in out, out


class TestAStableIdPasses:
    @pytest.mark.parametrize('parametrize', [
        pytest.param(
            '@pytest.mark.parametrize("value", [pytest.param(object(), id="<bare object()>")])',
            id='explicit-id',
        ),
        pytest.param('@pytest.mark.parametrize("value", ["0x04a00003"])', id='hex-literal-string'),
        pytest.param('@pytest.mark.parametrize("value", [1, "a", None, 2.5])', id='plain-literals'),
        pytest.param('@pytest.mark.parametrize("value", [object()])', id='default-positional-id'),
    ])
    def test_it_runs_green(self, inner: pytest.Pytester, parametrize: str) -> None:
        inner.makepyfile(test_inner=_module(f'{parametrize}\ndef test_param(value):\n    pass\n'))

        result = inner.runpytest_inprocess()

        assert result.ret == pytest.ExitCode.OK, result.stdout.str()
        outcomes = result.parseoutcomes()
        assert outcomes.get('failed', 0) == outcomes.get('errors', 0) == 0


class TestArming:
    def test_arming_twice_registers_the_plugin_once(self, pytester: pytest.Pytester) -> None:
        pytester.makeconftest(
            'from df_pytest_stable_ids import arm_stable_node_id_guard\n'
            '\n'
            '\n'
            'def pytest_configure(config):\n'
            '    arm_stable_node_id_guard(config)\n'
            '    arm_stable_node_id_guard(config)\n'
        )
        pytester.makeini(_INI)
        pytester.makepyfile(test_inner=(
            'def test_registered_once(request):\n'
            '    plugins = [\n'
            '        plugin for plugin in request.config.pluginmanager.get_plugins()\n'
            "        if type(plugin).__module__ == 'df_pytest_stable_ids'\n"
            '    ]\n'
            '    assert len(plugins) == 1, plugins\n'
        ))

        pytester.runpytest_inprocess().assert_outcomes(passed=1)


class TestTheFragmentPredicate:
    @pytest.mark.parametrize(('nodeid', 'fragment'), [
        pytest.param('t.py::t[<object object at 0x7f3a2b1c0d10>]', 'at 0x7f3a2b1c0d10', id='object-repr'),
        pytest.param('t.py::t[<function <lambda> at 0x7F3A>]', 'at 0x7F3A', id='upper-hex'),
        pytest.param("t.py::t[<MagicMock id='140234567'>]", "id='140234567'", id='mock-repr'),
        pytest.param("t.py::t[a-<Mock name='x' id='12'>]", "id='12'", id='named-mock'),
    ])
    def test_each_pattern_hits(self, nodeid: str, fragment: str) -> None:
        assert process_varying_fragment(nodeid) == fragment

    @pytest.mark.parametrize('nodeid', [
        pytest.param('t.py::t[0x04a00003]', id='hex-literal'),
        pytest.param('t.py::t[flat 0x1f]', id='at-inside-a-word'),
        pytest.param('t.py::t[at 0x]', id='no-hex-digits'),
        pytest.param('t.py::test_at_0x1f', id='underscore-not-space'),
        pytest.param("t.py::t[id='abc']", id='non-digit-id'),
        pytest.param("t.py::t[grid='12']", id='id-inside-a-word'),
        pytest.param('t.py::t[<bare object()>]', id='explicit-id'),
        pytest.param('t.py::t[param0]', id='positional'),
    ])
    def test_each_near_miss_does_not(self, nodeid: str) -> None:
        assert process_varying_fragment(nodeid) is None
