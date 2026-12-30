"""Contract tests of the S20 layering scanners in ``_layering_scan``.

The fixtures spell ``shared.cli_invoke`` imports and patch targets, so both
moved-name guards exclude this file from their whole-tree scans.
"""

from __future__ import annotations

import pytest
from _layering_scan import (
    FunctionLocalImport,
    MovedNameUse,
    allowlist_failures,
    function_local_first_party_imports,
    moved_name_uses,
)

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

OLD_MODULE = 'shared.cli_invoke'

#: A fixture subset of the cli_invoke block's MOVED map.
MOVED: dict[str, str] = {
    'AgentResult': 'shared.cli_result.AgentResult',
    'parse_claude_output': 'shared.cli_result.parse_claude_output',
    'is_zero_output_timeout': 'shared.cli_result.is_zero_output_timeout',
    'classify_cap_kill': 'shared.cli_result.classify_cap_kill',
    'BUDGET_EXHAUSTED_SUBTYPE': 'shared.cli_result.CliSubtype.ERROR_MAX_BUDGET_USD',
    'classify_agent_failure': 'shared.agent_failure.classify_agent_failure',
}


class TestFunctionLocalScanner:
    def test_function_body_import_is_found(self) -> None:
        source = 'def f():\n    from shared.cli_invoke import AgentResult\n'
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(2, 'shared.cli_invoke'),
        ]

    def test_method_and_nested_block_imports_are_found(self) -> None:
        source = (
            'class C:\n'
            '    def m(self):\n'
            '        if True:\n'
            '            import shared.usage_gate\n'
            '            from shared import cost_store\n'
        )
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(4, 'shared.usage_gate'),
            FunctionLocalImport(5, 'shared.cost_store'),
        ]

    def test_module_level_blocks_are_not_function_local(self) -> None:
        source = (
            'from typing import TYPE_CHECKING\n'
            'import shared.cli_result\n'
            'try:\n'
            '    from shared.vllm_bridge import VllmBridge\n'
            'except ImportError:\n'
            '    VllmBridge = None\n'
            'if TYPE_CHECKING:\n'
            '    from shared.usage_gate import UsageGate\n'
        )
        assert function_local_first_party_imports(source) == []

    def test_third_party_import_in_a_function_is_not_reported(self) -> None:
        source = 'def f():\n    import json\n    from pathlib import Path\n'
        assert function_local_first_party_imports(source) == []


class TestMovedNameScanner:
    """B17 fixtures: what the scanner reports, and how it names the fix."""

    @staticmethod
    def _uses(source: str) -> list[MovedNameUse]:
        return moved_name_uses('pkg/mod.py', source, old_module=OLD_MODULE, moved=MOVED)

    def test_an_importer_outside_the_allowlist_is_named_with_its_home(self) -> None:
        source = 'from shared.cli_invoke import AgentResult, invoke_with_cap_retry\n'
        uses = self._uses(source)
        assert uses == [
            MovedNameUse(
                'pkg/mod.py', 1, 'AgentResult', 'shared.cli_result.AgentResult', 'import',
                OLD_MODULE,
            ),
        ]
        [failure] = allowlist_failures(uses, {}, 'IMPORT_ALLOWLIST', old_module=OLD_MODULE)
        assert 'pkg/mod.py' in failure
        assert 'AgentResult' in failure
        assert 'shared.cli_result' in failure
        assert 'through shared.cli_invoke' in failure

    def test_a_patch_string_outside_the_allowlist_is_named_with_its_home(self) -> None:
        source = (
            'from unittest.mock import patch\n'
            "with patch('shared.cli_invoke.parse_claude_output'):\n"
            '    pass\n'
        )
        uses = self._uses(source)
        assert [(u.kind, u.name) for u in uses] == [('patch', 'parse_claude_output')]
        [failure] = allowlist_failures(uses, {}, 'PATCH_ALLOWLIST', old_module=OLD_MODULE)
        assert 'pkg/mod.py' in failure
        assert 'parse_claude_output' in failure
        assert 'shared.cli_result' in failure

    def test_a_module_alias_attribute_is_caught(self) -> None:
        source = 'import shared.cli_invoke as ci\n\ndef f(r):\n    return ci.classify_agent_failure(r)\n'
        assert [(u.kind, u.name, u.home) for u in self._uses(source)] == [
            ('import', 'classify_agent_failure', 'shared.agent_failure.classify_agent_failure'),
        ]

    def test_from_package_alias_and_bare_dotted_path_are_caught(self) -> None:
        source = (
            'import shared.cli_invoke\n'
            'from shared import cli_invoke as m\n'
            'a = m.AgentResult\n'
            'b = shared.cli_invoke.is_zero_output_timeout\n'
        )
        assert sorted(u.name for u in self._uses(source)) == ['AgentResult', 'is_zero_output_timeout']

    def test_function_local_and_type_checking_imports_are_caught(self) -> None:
        source = (
            'from typing import TYPE_CHECKING\n'
            'if TYPE_CHECKING:\n'
            '    from shared.cli_invoke import AgentResult\n'
            'def f():\n'
            '    from shared.cli_invoke import BUDGET_EXHAUSTED_SUBTYPE\n'
        )
        assert [u.name for u in self._uses(source)] == ['AgentResult', 'BUDGET_EXHAUSTED_SUBTYPE']

    def test_setattr_and_patch_object_on_an_alias_are_patches(self) -> None:
        source = (
            'from shared import cli_invoke\n'
            "monkeypatch.setattr(cli_invoke, 'AgentResult', object)\n"
            "patch.object(cli_invoke, 'classify_cap_kill')\n"
        )
        assert [(u.kind, u.name) for u in self._uses(source)] == [
            ('patch', 'AgentResult'), ('patch', 'classify_cap_kill'),
        ]

    def test_names_that_stayed_and_prose_are_not_reported(self) -> None:
        source = (
            'from shared.cli_invoke import invoke_with_cap_retry\n'
            "patch('shared.cli_invoke.invoke_with_cap_retry')\n"
            '"""shared.cli_invoke.AgentResult moved to shared.cli_result."""\n'
        )
        assert self._uses(source) == []

    @pytest.mark.parametrize('source', [
        pytest.param('AgentResult = (', id='no-old-module'),
        pytest.param('cli_invoke.AgentResult = (', id='old-module-unreachable'),
        pytest.param('from shared.cli_invoke import (', id='no-moved-name'),
    ])
    def test_a_source_that_cannot_hold_a_use_is_not_parsed(self, source: str) -> None:
        """Each source is a syntax error, so an empty answer means it was never parsed."""
        assert self._uses(source) == []

    def test_a_broken_source_that_could_hold_a_use_still_raises(self) -> None:
        with pytest.raises(SyntaxError):
            self._uses('from shared.cli_invoke import (AgentResult')
