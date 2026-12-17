"""Unit tests for the two AST detectors in ``_config_default_scan``.

The detectors back the sweep ratchets in ``test_code_default_hatch_guard.py``:
one finds a test asserting a package CODE DEFAULT off an un-isolated bare
``OrchestratorConfig()``; the other finds a blank or delete of
``ORCH_CONFIG_PATH``.  That module's docstring holds the incident and the
remedy.  Every case here drives a detector over a SYNTHETIC corpus written to
``tmp_path`` — never over real suite files, so these tests do not churn when
the suite changes.
"""
from __future__ import annotations

import pytest
from _config_default_scan import (
    DEFAULT_CONFIG,
    ConfigPathWrite,
    iter_config_path_blanking_sites,
    iter_default_asserting_tests,
)
from _synthetic_source import first_line_where, write_source

pytestmark = pytest.mark.medium


def _names(results):
    """Reduce detector output to a comparable ``{(class, test)}`` set."""
    return {(cls, test) for cls, test, _lineno, _attr, _lit in results}


#: A frozenset default's members, read live so no case spells them as literals.
_ALLOWLIST_MEMBERS = sorted(DEFAULT_CONFIG.escalation_revalidation_allowlist)


# ---------------------------------------------------------------------------
# MUST FLAG
# ---------------------------------------------------------------------------

class TestDetectorFlagsLandmines:
    """Shapes the detector is required to report."""

    def test_flags_int_default_equality(self, tmp_path):
        """``cfg.starvation_watchdog.skip_threshold == 50`` is the int shape."""
        src = write_source(tmp_path, 'test_synth_int.py', '''

def test_int_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_int_default')}, (
            f'expected the int-default landmine to be flagged; got {found!r}'
        )
        _cls, _test, lineno, attr, literal = found[0]
        assert attr == 'starvation_watchdog.skip_threshold', (
            f'expected the dotted attribute path; got {attr!r}'
        )
        assert literal == 50, f'expected the asserted literal; got {literal!r}'
        assert lineno > 0, f'expected a 1-indexed assertion line; got {lineno!r}'

    def test_flags_bool_default_via_is(self, tmp_path):
        """``is True`` is as much a default assertion as ``== True``."""
        src = write_source(tmp_path, 'test_synth_bool.py', '''

class TestBool:
    def test_bool_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.enabled is True
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {('TestBool', 'test_bool_default')}, (
            f'expected the bool-default landmine to be flagged; got {found!r}'
        )
        assert found[0][4] is True, f'expected literal True; got {found[0][4]!r}'

    def test_flags_empty_list_default(self, tmp_path):
        """The task-3886 exemplar shape: an empty-list default with a message."""
        src = write_source(tmp_path, 'test_synth_list.py', '''

def test_list_default():
    config = OrchestratorConfig()
    assert config.git.merge_config_only_full_gate_globs == [], (
        'globs default empty'
    )
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_list_default')}, (
            f'expected the exemplar list shape to be flagged; got {found!r}'
        )
        assert found[0][3] == 'git.merge_config_only_full_gate_globs', (
            f'expected the exemplar attribute path; got {found[0][3]!r}'
        )

    def test_flags_unhatched_sibling_of_a_hatched_test(self, tmp_path):
        """The unit is per-TEST, not per-FILE.

        A file that mentions ``code_default_config`` somewhere still harbours a
        landmine in any *other* test.  This is exactly the exclusion that made
        the task's own file-level candidate set drop ``test_config.py`` and
        ``test_verify.py`` — the two largest concentrations.
        """
        src = write_source(tmp_path, 'test_synth_mixed.py', '''
import pytest

@pytest.mark.usefixtures("code_default_config")
def test_hatched():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50


def test_unhatched_sibling():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_unhatched_sibling')}, (
            'a hatched test elsewhere in the file must not shield an unhatched '
            f'sibling; got {found!r}'
        )

    def test_flags_inline_bare_construction(self, tmp_path):
        """``OrchestratorConfig().x.y == literal`` binds no name at all.

        The most common one-line defaults test asserts straight off the
        construction, so the scan must not bail out when no name is bound.
        """
        src = write_source(tmp_path, 'test_synth_inline.py', '''

def test_inline_default():
    assert OrchestratorConfig().starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_inline_default')}, (
            f'expected the inline bare-construction landmine to be flagged; '
            f'got {found!r}'
        )
        _cls, _test, _lineno, attr, literal = found[0]
        assert attr == 'starvation_watchdog.skip_threshold', (
            f'expected the dotted path below the inline call; got {attr!r}'
        )
        assert literal == 50, f'expected the asserted literal; got {literal!r}'

    def test_flags_despite_a_non_autouse_isolating_fixture(self, tmp_path):
        """An isolating fixture isolates only the tests that request it."""
        src = write_source(tmp_path, 'test_synth_unrequested_fixture.py', '''
import pytest

@pytest.fixture
def isolated_config_env(monkeypatch, tmp_path):
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'project.yaml'))


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_default')}, (
            'a non-autouse fixture the test does not request must not shield '
            f'it; got {found!r}'
        )

    def test_flags_despite_an_autouse_fixture_in_a_sibling_class(self, tmp_path):
        """A class-level autouse fixture isolates its own class only."""
        src = write_source(tmp_path, 'test_synth_sibling_autouse.py', '''
import pytest

class A:
    @pytest.fixture(autouse=True)
    def _isolated(self, monkeypatch, tmp_path):
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'project.yaml'))


class B:
    def test_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {('B', 'test_default')}, (
            'an autouse fixture in a sibling class must not shield this '
            f'class; got {found!r}'
        )

    @pytest.mark.parametrize('test_def', [
        '''
def test_adhoc(monkeypatch):
    monkeypatch.setenv('ORCH_CONFIG_PATH', '')
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''',
        '''
def test_adhoc(monkeypatch):
    monkeypatch.delenv("ORCH_CONFIG_PATH", raising=False)
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''',
        '''
def test_adhoc():
    with patch.dict(os.environ, {'ORCH_CONFIG_PATH': ''}):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''',
    ], ids=['setenv-empty', 'delenv', 'patch-dict-empty'])
    def test_flags_cwd_dependent_env_idioms(self, tmp_path, test_def):
        """Blanking or deleting the variable is not isolation, because
        orchestrator/src/orchestrator/config.py::OrchestratorConfig.settings_customise_sources
        maps '' and unset alike to the CWD-relative config.yaml."""
        src = write_source(tmp_path, 'test_synth_env.py', f'''
import os
from unittest.mock import patch

{test_def}''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_adhoc')}, (
            f'a blank or delete of ORCH_CONFIG_PATH must not count as '
            f'isolation; got {found!r}'
        )

    @pytest.mark.parametrize('scoped_tests, expected', [
        ('''
class TestScoped:
    @pytest.fixture(autouse=True)
    def _isolated(self, monkeypatch):
        monkeypatch.setenv('ORCH_CONFIG_PATH', '')

    def test_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''', ('TestScoped', 'test_default')),
        ('''
@pytest.fixture(autouse=True)
def _isolated_config_env(monkeypatch):
    monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''', (None, 'test_default')),
    ], ids=['class-autouse-setenv-empty', 'module-autouse-delenv'])
    def test_flags_despite_an_autouse_fixture_that_only_blanks_the_variable(
        self, tmp_path, scoped_tests, expected,
    ):
        """An autouse fixture isolates only by the same rule a test body does."""
        src = write_source(tmp_path, 'test_synth_blanking_autouse.py', f'''
import pytest
{scoped_tests}''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {expected}, (
            'an autouse fixture that only blanks or deletes ORCH_CONFIG_PATH '
            f'must not shield its scope; got {found!r}'
        )

    def test_flags_a_mere_mention_of_the_variable(self, tmp_path):
        """Reading the variable writes nothing, so it isolates nothing."""
        src = write_source(tmp_path, 'test_synth_mention.py', '''
import os


def test_mentions():
    assert 'ORCH_CONFIG_PATH' in os.environ
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_mentions')}, (
            f'a mere mention of ORCH_CONFIG_PATH must not count as isolation; '
            f'got {found!r}'
        )

    def test_flags_despite_a_module_pytestmark_not_naming_the_hatch(
        self, tmp_path,
    ):
        """Only a ``pytestmark`` that names the hatch isolates the module."""
        src = write_source(tmp_path, 'test_synth_other_pytestmark.py', '''
import pytest
pytestmark = pytest.mark.timeout(300)


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_default')}, (
            'a module pytestmark that does not name code_default_config must '
            f'not shield the module; got {found!r}'
        )


class TestDetectorFlagsComputedRightHandSides:
    """A right-hand side that EVALUATES to the default is as much a landmine as
    a literal spelling of it."""

    @pytest.mark.parametrize('rhs', ['5 * 10', '100 // 2', '2 ** 6 - 14'],
                             ids=['mult', 'floordiv', 'pow-sub'])
    def test_flags_constant_arithmetic(self, tmp_path, rhs):
        """Arithmetic over literals, which ``ast.literal_eval`` rejects."""
        src = write_source(tmp_path, 'test_synth_arith.py', f'''

def test_arith_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == {rhs}
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_arith_default')}, (
            f'expected `== {rhs}` to be flagged; got {found!r}'
        )
        value = found[0][4]
        assert value == 50 and type(value) is int, (
            f'expected the evaluated int value 50; got {value!r}'
        )

    def test_flags_local_bound_once_to_a_literal(self, tmp_path):
        """A name bound exactly once to a literal stands for that literal."""
        src = write_source(tmp_path, 'test_synth_local.py', '''

def test_local_default():
    cfg = OrchestratorConfig()
    expected = 50
    assert cfg.starvation_watchdog.skip_threshold == expected
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_local_default')}, (
            f'expected `== expected` bound to the default to be flagged; '
            f'got {found!r}'
        )

    def test_flags_rhs_computed_from_another_attribute_of_the_same_config(
        self, tmp_path,
    ):
        """The task-4481 exemplar: both sides read DIFFERENT undeclared keys."""
        src = write_source(tmp_path, 'test_synth_derived.py', '''

def test_derived_default():
    config = OrchestratorConfig()
    warm_lane_gib = config.git.warm_lane_min_free_gib
    expected = warm_lane_gib * 1024 ** 3
    assert config.no_landings_breaker_disk_free_floor_bytes == expected
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_derived_default')}, (
            f'expected the derived-RHS exemplar to be flagged; got {found!r}'
        )
        _cls, _test, _lineno, attr, value = found[0]
        assert attr == 'no_landings_breaker_disk_free_floor_bytes', (
            f'expected the asserted attribute path; got {attr!r}'
        )
        assert value == DEFAULT_CONFIG.no_landings_breaker_disk_free_floor_bytes, (
            f'expected the RHS valued under package defaults; got {value!r}'
        )

    def test_flags_rhs_rooted_at_an_inline_bare_config(self, tmp_path):
        """An inline bare construction on the RIGHT is a config root too."""
        src = write_source(tmp_path, 'test_synth_derived_inline.py', '''

def test_derived_inline_default():
    cfg = OrchestratorConfig()
    assert cfg.no_landings_breaker_disk_free_floor_bytes == OrchestratorConfig().git.warm_lane_min_free_gib * 1024 ** 3
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_derived_inline_default')}, (
            f'expected an RHS rooted at an inline bare config to be flagged; '
            f'got {found!r}'
        )

    @pytest.mark.parametrize('rhs', [
        'frozenset({' + ', '.join(map(repr, _ALLOWLIST_MEMBERS)) + '})',
        f'frozenset({_ALLOWLIST_MEMBERS!r})',
    ], ids=['set-literal-arg', 'list-arg'])
    def test_flags_collection_constructor_over_a_literal(self, tmp_path, rhs):
        """There is no frozenset literal, so ``frozenset({...})`` is how a
        frozenset default is spelled — and ``ast.literal_eval`` rejects it."""
        src = write_source(tmp_path, 'test_synth_ctor.py', f'''

def test_ctor_default():
    cfg = OrchestratorConfig()
    assert cfg.escalation_revalidation_allowlist == {rhs}
''')
        found = list(iter_default_asserting_tests(src))
        assert _names(found) == {(None, 'test_ctor_default')}, (
            f'expected `== {rhs}` to be flagged; got {found!r}'
        )
        _cls, _test, _lineno, attr, value = found[0]
        assert attr == 'escalation_revalidation_allowlist', (
            f'expected the asserted attribute path; got {attr!r}'
        )
        assert value == DEFAULT_CONFIG.escalation_revalidation_allowlist, (
            f'expected the constructed value; got {value!r}'
        )


# ---------------------------------------------------------------------------
# MUST NOT FLAG
# ---------------------------------------------------------------------------

class TestDetectorHonoursIsolation:
    """Shapes the detector must stay silent about.

    A committed ratchet may admit false negatives; it may not admit false
    positives.
    """

    @pytest.mark.parametrize('mark', [
        '@pytest.mark.usefixtures("code_default_config")',
        "@pytest.mark.usefixtures('code_default_config')",
    ], ids=['double-quoted', 'single-quoted'])
    def test_per_test_usefixtures_mark(self, tmp_path, mark):
        """The sanctioned hatch, in either quote spelling."""
        src = write_source(tmp_path, 'test_synth_mark.py', f'''
import pytest

{mark}
def test_hatched():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'the sanctioned hatch spelled {mark!r} must be honoured'
        )

    def test_class_level_usefixtures_mark(self, tmp_path):
        """A class-level mark hatches every method in the class."""
        src = write_source(tmp_path, 'test_synth_classmark.py', '''
import pytest

@pytest.mark.usefixtures("code_default_config")
class TestHatched:
    def test_one(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50

    def test_two(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.enabled is True
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a class-level usefixtures mark must hatch every method in the class'
        )

    def test_direct_fixture_argument(self, tmp_path):
        """Requesting the fixture by name is equivalent to the mark."""
        src = write_source(tmp_path, 'test_synth_arg.py', '''

def test_hatched(code_default_config):
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a direct `code_default_config` fixture argument must be honoured'
        )

    @pytest.mark.parametrize('repoint', [
        "monkeypatch.setenv('ORCH_CONFIG_PATH', str(p))",
        "monkeypatch.setenv(name='ORCH_CONFIG_PATH', value=str(p))",
        "os.environ['ORCH_CONFIG_PATH'] = str(p)",
        "patch.dict(os.environ, {'ORCH_CONFIG_PATH': str(p)}).start()",
        "patch.dict(os.environ, ORCH_CONFIG_PATH=str(p)).start()",
        "patch.dict('os.environ', {'ORCH_CONFIG_PATH': str(p)}, clear=True).start()",
    ], ids=['setenv', 'setenv-keywords', 'environ-subscript', 'patch-dict',
            'patch-dict-keyword', 'patch-dict-string-target-clearing'])
    def test_explicit_repoint_of_the_config(self, tmp_path, repoint):
        """A test reading its own project file is not reading the operational one."""
        src = write_source(tmp_path, 'test_synth_repoint.py', f'''
import os
from unittest.mock import patch


def test_repointed(monkeypatch, tmp_path):
    p = tmp_path / 'project.yaml'
    {repoint}
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an explicit re-point of ORCH_CONFIG_PATH must be honoured as '
            'isolation'
        )

    @pytest.mark.parametrize('scoped_tests', [
        '''
pytestmark = pytest.mark.usefixtures("code_default_config")


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''',
        '''
pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config')]


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''',
        '''
class TestHatched:
    pytestmark = pytest.mark.usefixtures("code_default_config")

    def test_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''',
    ], ids=['module', 'module-list', 'class-body'])
    def test_pytestmark_naming_the_hatch(self, tmp_path, scoped_tests):
        """``pytestmark`` applies its marks to every test in its scope."""
        src = write_source(tmp_path, 'test_synth_pytestmark.py', f'''
import pytest
{scoped_tests}''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a pytestmark naming code_default_config must hatch every test in '
            'its scope'
        )

    def test_config_built_with_kwargs(self, tmp_path):
        """Only a BARE ``OrchestratorConfig()`` inherits the ambient config."""
        src = write_source(tmp_path, 'test_synth_kwargs.py', '''
from orchestrator.config import GitConfig, OrchestratorConfig


def test_explicit():
    cfg = OrchestratorConfig(git=GitConfig(main_branch='main'))
    assert cfg.git.merge_config_only_full_gate_globs == []
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a config constructed with explicit kwargs is not a bare-default '
            'landmine'
        )

    @pytest.mark.parametrize('write, asserted', [
        ('cfg.starvation_watchdog.skip_threshold = 50',
         'cfg.starvation_watchdog.skip_threshold == 50'),
        ('cfg.git.merge_config_only_full_gate_globs[:] = []',
         'cfg.git.merge_config_only_full_gate_globs == []'),
        ('cfg.git.warm_lane_min_free_gib = 7',
         'cfg.no_landings_breaker_disk_free_floor_bytes == '
         'cfg.git.warm_lane_min_free_gib * 1024 ** 3'),
    ], ids=['attribute', 'subscript', 'rhs-attribute'])
    def test_config_written_through_before_the_assertion(
        self, tmp_path, write, asserted,
    ):
        """A config the test itself wrote into no longer reads package defaults."""
        src = write_source(tmp_path, 'test_synth_written_through.py', f'''

def test_written_through():
    cfg = OrchestratorConfig()
    {write}
    assert {asserted}
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'a config written through by `{write}` must not be valued at '
            f'package defaults'
        )

    def test_literal_differing_from_the_default(self, tmp_path):
        """An assertion that does not match the package default is not a
        default assertion at all."""
        src = write_source(tmp_path, 'test_synth_other.py', '''

def test_not_a_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 9999
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'only literals equal to the package default may be flagged'
        )

    def test_inline_construction_under_the_hatch(self, tmp_path):
        """The inline shape is honoured by the hatch like the bound shape."""
        src = write_source(tmp_path, 'test_synth_inline_hatched.py', '''
import pytest

@pytest.mark.usefixtures("code_default_config")
def test_inline_default():
    assert OrchestratorConfig().starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an inline bare construction under the sanctioned hatch must be '
            'honoured'
        )

    def test_inline_construction_with_kwargs(self, tmp_path):
        """Only a BARE inline call is a root; any other Call root is not."""
        src = write_source(tmp_path, 'test_synth_inline_kwargs.py', '''
from orchestrator.config import GitConfig, OrchestratorConfig


def test_inline_explicit():
    assert OrchestratorConfig(git=GitConfig(main_branch='main')).git.merge_config_only_full_gate_globs == []
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an inline config constructed with explicit kwargs is not a '
            'bare-default landmine'
        )

    def test_class_level_autouse_fixture_repointing_the_config(self, tmp_path):
        """An autouse fixture in the test's class isolates like the test body."""
        src = write_source(tmp_path, 'test_synth_class_autouse.py', '''
import pytest

class TestIsolated:
    @pytest.fixture(autouse=True)
    def _isolated(self, monkeypatch, tmp_path):
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'project.yaml'))

    def test_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a class-level autouse fixture re-pointing ORCH_CONFIG_PATH must '
            'be honoured as isolation'
        )

    def test_module_level_autouse_fixture_repointing_the_config(self, tmp_path):
        """An autouse fixture at module scope isolates every test in the file."""
        src = write_source(tmp_path, 'test_synth_module_autouse.py', '''
import pytest

@pytest.fixture(autouse=True)
def _isolated_config_env(monkeypatch, tmp_path):
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'project.yaml'))


def test_default():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a module-level autouse fixture re-pointing ORCH_CONFIG_PATH must '
            'be honoured as isolation'
        )

    def test_autouse_fixture_requesting_the_hatch(self, tmp_path):
        """The ``test_verify_load_stamp.py`` shape: autouse requests the hatch."""
        src = write_source(tmp_path, 'test_synth_autouse_hatch.py', '''
import pytest

class TestPinned:
    @pytest.fixture(autouse=True)
    def _pin(self, code_default_config):
        pass

    def test_default(self):
        cfg = OrchestratorConfig()
        assert cfg.starvation_watchdog.skip_threshold == 50
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an autouse fixture requesting code_default_config must be '
            'honoured as isolation'
        )


class TestDetectorRefusesUnsoundComputedRightHandSides:
    """A committed ratchet may admit false negatives; it may not admit false positives."""

    def test_rhs_reading_the_asserted_path_holds_under_any_declaration(self, tmp_path):
        """Both sides track a declaration of the same key, so neither is a landmine."""
        src = write_source(tmp_path, 'test_synth_overlap.py', '''

def test_same_key_both_sides():
    cfg = OrchestratorConfig()
    other = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == other.starvation_watchdog.skip_threshold
    assert cfg.git.warm_lane_min_free_gib == OrchestratorConfig().git.warm_lane_min_free_gib * 1
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an RHS reading the asserted path itself must not be flagged'
        )

    @pytest.mark.parametrize('rhs', [
        '50 * 2 ** 100000 // 2 ** 100000',
        '50 * (10 ** 64) ** 64 // (10 ** 64) ** 64',
    ], ids=['huge-exponent', 'huge-base'])
    def test_oversized_power_is_not_evaluated(self, tmp_path, rhs):
        """A pathological power must not stall the whole-suite ratchet.

        Bounding the exponent alone is not enough: each nested power
        multiplies the width of an already-large base again.
        """
        src = write_source(tmp_path, 'test_synth_pow.py', f'''

def test_huge_power():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == {rhs}
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'`{rhs}` computes an oversized int and must not be evaluated'
        )

    @pytest.mark.parametrize('bindings, name', [
        ('x = x + 1', 'x'),
        ('a = b\n    b = a', 'a'),
    ], ids=['self-referential', 'mutually-referential'])
    def test_cyclic_local_is_not_resolved(self, tmp_path, bindings, name):
        """A local defined in terms of itself has no value to give, and must
        not recurse the scan to death trying."""
        src = write_source(tmp_path, 'test_synth_cycle.py', f'''

def test_cycle():
    cfg = OrchestratorConfig()
    {bindings}
    assert cfg.starvation_watchdog.skip_threshold == {name}
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'a cyclic local `{bindings!r}` must not be resolved'
        )

    @pytest.mark.parametrize('nested_scope, nested_binding, asserted', [
        ('def helper():', 'EXPECTED = 50',
         'OrchestratorConfig().starvation_watchdog.skip_threshold == EXPECTED'),
        ('class Helper:', 'EXPECTED = 50',
         'OrchestratorConfig().starvation_watchdog.skip_threshold == EXPECTED'),
        ('def helper():', 'cfg = OrchestratorConfig()',
         'cfg.starvation_watchdog.skip_threshold == 50'),
    ], ids=['local-in-def', 'local-in-class', 'bare-config-in-def'])
    def test_binding_in_a_nested_scope_is_not_the_tests_own(
        self, tmp_path, nested_scope, nested_binding, asserted,
    ):
        """The test reads the MODULE global; the nested binding is another
        variable that merely shares its name."""
        src = write_source(tmp_path, 'test_synth_nested_scope.py', f'''
from orchestrator.config import OrchestratorConfig, StarvationWatchdogConfig

EXPECTED = OrchestratorConfig().starvation_watchdog.skip_threshold
cfg = OrchestratorConfig(
    starvation_watchdog=StarvationWatchdogConfig(skip_threshold=50),
)


def test_reads_module_globals():
    {nested_scope}
        {nested_binding}
    assert {asserted}
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'`{nested_binding}` inside `{nested_scope}` must not stand for '
            f'the module global the test reads'
        )

    def test_name_reached_mutable_value_is_not_resolved(self, tmp_path):
        """The scan cannot see a mutation between binding and assertion."""
        src = write_source(tmp_path, 'test_synth_mutated.py', '''

def test_mutated_local():
    cfg = OrchestratorConfig()
    expected = []
    expected.append('*.yaml')
    assert cfg.git.merge_config_only_full_gate_globs == expected
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a mutable value reached through a name must not be resolved'
        )

    def test_rebound_local_is_not_resolved(self, tmp_path):
        """The scan cannot know which of two bindings the assertion sees."""
        src = write_source(tmp_path, 'test_synth_rebound.py', '''
from orchestrator.config import OrchestratorConfig, load_config


def test_rebound(config_path):
    cfg = OrchestratorConfig()
    expected = 50
    expected = load_config(config_path).starvation_watchdog.skip_threshold
    assert cfg.starvation_watchdog.skip_threshold == expected
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a local bound more than once must not be resolved'
        )

    def test_rhs_rooted_at_a_non_bare_config(self, tmp_path):
        """Only a bare config's attributes are valued under package defaults."""
        src = write_source(tmp_path, 'test_synth_loaded_rhs.py', '''
from orchestrator.config import OrchestratorConfig, load_config


def test_loaded_rhs(config_path):
    cfg = OrchestratorConfig()
    other = load_config(config_path)
    assert cfg.no_landings_breaker_disk_free_floor_bytes == other.git.warm_lane_min_free_gib * 1024 ** 3
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'an RHS rooted at a non-bare config must not be resolved'
        )

    @pytest.mark.parametrize('rhs', ['25 * 2.0', '100 / 2', 'max(50, 0)'],
                             ids=['float-product', 'true-division', 'call'])
    def test_unevaluable_or_type_mismatched_rhs(self, tmp_path, rhs):
        """A float result never matches an int default; a call is not evaluated."""
        src = write_source(tmp_path, 'test_synth_mismatch.py', f'''

def test_mismatch():
    cfg = OrchestratorConfig()
    assert cfg.starvation_watchdog.skip_threshold == {rhs}
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            f'`== {rhs}` must not be flagged against an int default'
        )

    def test_constructor_over_an_unresolvable_argument(self, tmp_path):
        """A constructor is valued only when its argument is."""
        src = write_source(tmp_path, 'test_synth_ctor_call.py', '''

def test_ctor_over_call():
    cfg = OrchestratorConfig()
    assert cfg.escalation_revalidation_allowlist == frozenset(load_categories())
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a constructor over an unevaluable argument must not be resolved'
        )

    def test_shadowed_constructor_name(self, tmp_path):
        """A locally bound ``frozenset`` is not the builtin."""
        src = write_source(tmp_path, 'test_synth_ctor_shadowed.py', f'''

def test_shadowed_ctor(make_allowlist):
    frozenset = make_allowlist
    cfg = OrchestratorConfig()
    assert cfg.escalation_revalidation_allowlist == frozenset({_ALLOWLIST_MEMBERS!r})
''')
        assert list(iter_default_asserting_tests(src)) == [], (
            'a shadowed constructor name must not be treated as the builtin'
        )


# ---------------------------------------------------------------------------
# BLANKING-SITE DETECTOR
# ---------------------------------------------------------------------------

#: One blank or delete in each kind of scope; each site's line is tagged
#: ``# site: <qualname>`` so the expected line numbers are read, not counted.
_BLANKING_SITES_MODULE = '''
import os
from unittest.mock import patch

import pytest


@pytest.fixture
def module_fixture(monkeypatch):
    monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)  # site: module_fixture


def _helper(monkeypatch):
    monkeypatch.setenv('ORCH_CONFIG_PATH', '')  # site: _helper


def test_module_level():
    with patch.dict(os.environ, {'ORCH_CONFIG_PATH': ''}):  # site: test_module_level
        pass


class TestX:
    @pytest.fixture(autouse=True)
    def _isolated(self, monkeypatch):
        monkeypatch.setenv('ORCH_CONFIG_PATH', '')  # site: TestX._isolated

    def test_y(self, monkeypatch):
        monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)  # site: TestX.test_y
'''


def _tagged_line(source: str, qualname: str) -> int:
    """1-indexed line of *source* tagged ``# site: <qualname>``."""
    tag = f'# site: {qualname}'
    return first_line_where(source, lambda line: line.endswith(tag))


class TestBlankingSiteDetector:
    """``iter_config_path_blanking_sites`` reports every blank or delete of
    ``ORCH_CONFIG_PATH``, in whatever scope it sits, and nothing else."""

    def test_yields_every_blank_and_delete_with_its_scope(self, tmp_path):
        src = write_source(tmp_path, 'test_synth_sites.py', _BLANKING_SITES_MODULE)
        expected = [
            (qualname, _tagged_line(_BLANKING_SITES_MODULE, qualname), kind)
            for qualname, kind in [
                ('module_fixture', ConfigPathWrite.DELETE),
                ('_helper', ConfigPathWrite.BLANK),
                ('test_module_level', ConfigPathWrite.BLANK),
                ('TestX._isolated', ConfigPathWrite.BLANK),
                ('TestX.test_y', ConfigPathWrite.DELETE),
            ]
        ]
        found = sorted(iter_config_path_blanking_sites(src), key=lambda s: s[1])
        assert found == expected, (
            f'expected one (qualname, line, kind) per blanking site; got {found!r}'
        )

    @pytest.mark.parametrize('stmt, kind', [
        ("monkeypatch.setenv(name='ORCH_CONFIG_PATH', value='')",
         ConfigPathWrite.BLANK),
        ("os.environ['ORCH_CONFIG_PATH'] = ''", ConfigPathWrite.BLANK),
        ("with patch.dict(os.environ, ORCH_CONFIG_PATH=''):\n        pass",
         ConfigPathWrite.BLANK),
        ("monkeypatch.delenv(name='ORCH_CONFIG_PATH')", ConfigPathWrite.DELETE),
        ("os.environ.pop('ORCH_CONFIG_PATH', None)", ConfigPathWrite.DELETE),
        ("del os.environ['ORCH_CONFIG_PATH']", ConfigPathWrite.DELETE),
        ("with patch.dict(os.environ, clear=True):\n        pass",
         ConfigPathWrite.DELETE),
        ("with patch.dict('os.environ', {'PATH': '/bin'}, clear=True):\n        pass",
         ConfigPathWrite.DELETE),
    ], ids=['setenv-keywords', 'environ-subscript', 'patch-dict-keyword',
            'delenv-keyword', 'environ-pop', 'environ-del', 'patch-dict-clear',
            'patch-dict-clear-other-keys'])
    def test_classifies_each_spelling_of_a_blank_or_delete(
        self, tmp_path, stmt, kind,
    ):
        src = write_source(tmp_path, 'test_synth_spellings.py', f'''
import os
from unittest.mock import patch


def test_z(monkeypatch):
    {stmt}
''')
        found = [found_kind for _q, _l, found_kind in iter_config_path_blanking_sites(src)]
        assert found == [kind], (
            f'`{stmt}` writes ORCH_CONFIG_PATH as {kind.name}; got {found!r}'
        )

    @pytest.mark.parametrize('stmt', [
        "monkeypatch.setenv('ORCH_CONFIG_PATH', str(p))",
        "with patch.dict(os.environ, {'ORCH_CONFIG_PATH': str(p)}):\n        pass",
        "os.environ['ORCH_CONFIG_PATH'] = str(p)",
        "fake_environ = {'ORCH_CONFIG_PATH': ''}\n"
        "    monkeypatch.setattr(verify.os, 'environ', fake_environ)",
        "with patch.dict(fake_environ, {'ORCH_CONFIG_PATH': ''}, clear=True):\n"
        "        pass",
        "with patch.dict(os.environ, env, clear=True):\n        pass",
        "with patch.dict(os.environ, {**env}, clear=True):\n        pass",
        "os.environ.pop('TZ', None)",
        "assert 'ORCH_CONFIG_PATH' not in os.environ",
        "assert os.environ.get('ORCH_CONFIG_PATH', '') == ''",
    ], ids=['setenv-path', 'patch-dict-path', 'environ-subscript-path',
            'subprocess-env-dict', 'patch-dict-other-mapping',
            'patch-dict-clear-unreadable-values',
            'patch-dict-clear-unpacked-values', 'environ-pop-other-key',
            'membership-read', 'get-read'])
    def test_yields_nothing_for_a_non_blanking_mention(self, tmp_path, stmt):
        src = write_source(tmp_path, 'test_synth_non_sites.py', f'''
import os
from unittest.mock import patch

from orchestrator import verify


def test_z(monkeypatch, tmp_path, env, fake_environ):
    p = tmp_path / 'project.yaml'
    {stmt}
''')
        found = list(iter_config_path_blanking_sites(src))
        assert found == [], (
            f'`{stmt}` neither blanks nor deletes ORCH_CONFIG_PATH; got {found!r}'
        )
