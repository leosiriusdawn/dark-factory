"""Guard tests: no orchestrator test may assert a CODE DEFAULT off an
un-isolated bare ``OrchestratorConfig()``.

Incident (task 3886). ``test_verify.py::TestMergeConfigOnlyDiffForcesFullGate::
test_empty_globs_default_config_returns_false`` asserted
``config.git.merge_config_only_full_gate_globs == []`` against a bare
``OrchestratorConfig()``.  The autouse ``_isolate_orch_config`` fixture
(``conftest.py``) pins ``ORCH_CONFIG_PATH`` at the *operational*
``dark-factory-orchestrator.yaml``, so that assertion passed only because the
repo happens NOT to declare that key.  The moment an operator declares it the
test goes red — a landmine armed by an ops edit, in a file nobody thought to
pre-check, failing a test that was never about that operator's change.

The sanctioned defusal is the opt-in ``code_default_config`` fixture, which
re-points ``ORCH_CONFIG_PATH`` at a guaranteed-absent file so only the
package-bundled ``defaults.yaml`` loads.  Applied as
``@pytest.mark.usefixtures("code_default_config")``, it makes the assertion
mean what the test's own name already claims.

This module holds two things (the unit tests of the two AST detectors in
``_config_default_scan`` live in ``test_config_default_scan.py``):

* two sweep ratchets, each ONE test over the shared tree pass that first
  checks the pass covered every collected ``test_*.py`` file and then fails
  with one report naming every offending file: one bans un-isolated
  default assertions; the other bans blanking or deleting
  ``ORCH_CONFIG_PATH``, which isolates only by accident of cwd, except for the
  tests in ``_ABSENT_CONFIG_PATH_IS_THE_PRECONDITION``, whose every entry is
  itself checked to still name a live site;
* contract guards pinning the premises every repair rests on: the hatch
  really does yield package defaults, it is NOT autouse, and
  ``require_code_default_config``, which helpers call, admits only its state.
"""
from __future__ import annotations

import os
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest
from _code_default_hatch import require_code_default_config
from _config_default_scan import (
    CONFIG_CLASS_NAME,
    DEFAULT_CONFIG,
    ConfigPathWrite,
    config_path_blanking_sites_in,
    default_asserting_tests_in,
)
from _synthetic_source import first_line_where, write_source
from _tree_scan import (
    TREE_PASS_XDIST_GROUP,
    ParsedModule,
    TreeAnalysis,
    TreePass,
    orchestrator_test_modules,
)

from orchestrator.config import OrchestratorConfig

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]




# ---------------------------------------------------------------------------
# THE RATCHETS
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _HatchFacts:
    """One suite module's findings for both ratchets; each asserted value as its repr."""

    default_assertions: tuple[tuple[str | None, str, int, str, str], ...]
    blanking_sites: tuple[tuple[str, int, ConfigPathWrite], ...]


def _default_assertion_facts(module: ParsedModule) -> tuple[tuple[str | None, str, int, str, str], ...]:
    if not module.may_name(CONFIG_CLASS_NAME):
        return ()
    return tuple(
        (cls, test, lineno, attr, repr(value))
        for cls, test, lineno, attr, value in default_asserting_tests_in(module.tree)
    )


def _hatch_facts(module: ParsedModule) -> _HatchFacts:
    return _HatchFacts(
        default_assertions=_default_assertion_facts(module),
        blanking_sites=tuple(config_path_blanking_sites_in(module.tree)),
    )


ANALYSIS = TreeAnalysis(name=Path(__file__).stem, files=orchestrator_test_modules, extract=_hatch_facts)
TREE_ANALYSES = (ANALYSIS,)


def _ratchet_facts(path: Path) -> _HatchFacts:
    probe = TreeAnalysis('hatch_probe', files=lambda: [path], extract=_hatch_facts)
    return TreePass.run([probe]).facts(probe)[path]


@pytest.mark.parametrize('binding, asserted_root', [
    ('', 'ＯrchestratorConfig()'),
    (f'cfg = {CONFIG_CLASS_NAME}()', 'cfg'),
], ids=['nfkc-spelled-direct-call', 'bound-name'])
def test_the_ratchet_extract_reports_each_spelling_of_a_bare_config(tmp_path, binding, asserted_root):
    leaf = f'{_PROBE_SECTION}.{_PROBE_LEAF}'
    source = write_source(tmp_path.resolve(), 'test_synth_ratchet_probe.py', (
        'def test_default():\n'
        f'    {binding}\n'
        f'    assert {asserted_root}.{leaf} == {_probe_default()!r}\n'
    ))

    found = [(cls, test, attr) for cls, test, _lineno, attr, _value in _ratchet_facts(source).default_assertions]

    assert found == [(None, 'test_default', leaf)]


def test_the_ratchet_extract_reports_a_blanking_site_in_a_module_naming_no_config(tmp_path):
    source = write_source(tmp_path.resolve(), 'test_synth_blanking_probe.py', (
        'def test_isolated(monkeypatch):\n'
        "    monkeypatch.delenv('ORCH_CONFIG_PATH')\n"
    ))

    facts = _ratchet_facts(source)

    assert facts.default_assertions == ()
    assert [(qualname, kind) for qualname, _lineno, kind in facts.blanking_sites] == [
        ('test_isolated', ConfigPathWrite.DELETE),
    ]


def _corpus_facts(*paths: Path) -> Mapping[Path, _HatchFacts]:
    """The hatch facts of several synthetic files, through the public TreePass seam."""
    probe = TreeAnalysis('hatch_corpus_probe', files=lambda: list(paths), extract=_hatch_facts)
    return TreePass.run([probe]).facts(probe)


def _default_asserting_source(test_name: str) -> str:
    return (
        f'from orchestrator.config import {CONFIG_CLASS_NAME}\n'
        '\n'
        '\n'
        f'def {test_name}():\n'
        f'    cfg = {CONFIG_CLASS_NAME}()\n'
        f'    assert cfg.{_PROBE_SECTION}.{_PROBE_LEAF} == {_probe_default()!r}\n'
    )


_CLEAN_SOURCE = 'def test_clean():\n    assert True\n'


class TestTheSweepReports:
    """The collapsed sweeps' report helpers over a synthetic multi-file corpus."""

    def test_the_default_report_names_every_offending_file_and_test(self, tmp_path):
        root = tmp_path.resolve()
        first = write_source(root, 'test_synth_first.py', _default_asserting_source('test_first_default'))
        second = write_source(root, 'test_synth_second.py', _default_asserting_source('test_second_default'))
        clean = write_source(root, 'test_synth_clean.py', _CLEAN_SOURCE)
        facts = _corpus_facts(first, second, clean)

        report = _unhatched_default_report(facts)

        assert isinstance(report, str), f'expected one report; got {report!r}'
        line = _tagged_assert_line(_default_asserting_source('test_first_default'))
        for name, test in ((first.name, 'test_first_default'), (second.name, 'test_second_default')):
            assert name in report, f'{name} offends but is not named:\n{report}'
            assert f'{test}  line {line}' in report, f'{test} is not named with its line:\n{report}'
        assert clean.name not in report, f'the clean file must not be named:\n{report}'
        assert 'code_default_config' in report, f'the remedy is missing:\n{report}'

    def test_the_default_report_orders_its_sections_by_path(self, tmp_path):
        root = tmp_path.resolve()
        first = write_source(root, 'test_synth_a_first.py', _default_asserting_source('test_a'))
        second = write_source(root, 'test_synth_b_second.py', _default_asserting_source('test_b'))
        unsorted = {path: facts for path, facts in reversed(list(_corpus_facts(first, second).items()))}
        assert list(unsorted) == [second, first], 'the corpus must be handed over out of path order'

        report = _unhatched_default_report(unsorted)

        assert isinstance(report, str), f'expected one report; got {report!r}'
        assert report.index(first.name) < report.index(second.name), (
            f'sections must follow path order, not the mapping order:\n{report}'
        )

    def test_the_default_report_is_none_over_a_clean_corpus(self, tmp_path):
        root = tmp_path.resolve()
        facts = _corpus_facts(
            write_source(root, 'test_synth_clean_a.py', _CLEAN_SOURCE),
            write_source(root, 'test_synth_clean_b.py', _CLEAN_SOURCE),
        )

        assert _unhatched_default_report(facts) is None

    def test_the_isolation_report_names_every_blanking_file_and_qualname(self, tmp_path):
        facts, sites = self._blanking_corpus(tmp_path)

        report = _cwd_dependent_isolation_report(facts, frozenset())

        assert isinstance(report, str), f'expected one report; got {report!r}'
        for name, qualname in sites:
            assert name in report, f'{name} blanks ORCH_CONFIG_PATH but is not named:\n{report}'
            assert qualname in report, f'{qualname} is not named:\n{report}'
        (deleting_name, _), (blanking_name, _) = sites
        assert report.index(blanking_name) < report.index(deleting_name), (
            f'sections must follow path order:\n{report}'
        )

    def test_the_isolation_report_is_none_when_every_site_is_exempt(self, tmp_path):
        facts, sites = self._blanking_corpus(tmp_path)

        assert _cwd_dependent_isolation_report(facts, frozenset(sites)) is None

    def test_the_isolation_report_names_only_the_unexempted_file(self, tmp_path):
        facts, sites = self._blanking_corpus(tmp_path)
        (exempt_name, exempt_qualname), (other_name, other_qualname) = sites

        report = _cwd_dependent_isolation_report(facts, frozenset({(exempt_name, exempt_qualname)}))

        assert isinstance(report, str), f'expected one report; got {report!r}'
        assert other_name in report and other_qualname in report, report
        assert exempt_name not in report and exempt_qualname not in report, (
            f'the exempt site must not be reported:\n{report}'
        )

    @staticmethod
    def _blanking_corpus(tmp_path: Path) -> tuple[Mapping[Path, _HatchFacts], list[tuple[str, str]]]:
        root = tmp_path.resolve()
        deleting = write_source(root, 'test_synth_deleting.py', (
            'def test_deletes(monkeypatch):\n'
            "    monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)\n"
        ))
        blanking = write_source(root, 'test_synth_blanking.py', (
            'class TestBlanks:\n'
            '    def test_blanks(self, monkeypatch):\n'
            "        monkeypatch.setenv('ORCH_CONFIG_PATH', '')\n"
        ))
        sites = [(deleting.name, 'test_deletes'), (blanking.name, 'TestBlanks.test_blanks')]
        return _corpus_facts(deleting, blanking), sites

    def test_uncovered_modules_names_the_listed_modules_the_pass_missed(self, tmp_path):
        root = tmp_path.resolve()
        covered = write_source(root, 'test_synth_covered.py', _CLEAN_SOURCE)
        missed = write_source(root, 'test_synth_missed.py', _CLEAN_SOURCE)
        facts = _corpus_facts(covered)

        assert _uncovered_modules(facts, (covered, missed)) == {missed}
        assert _uncovered_modules(facts, (covered,)) == set()


def _tagged_assert_line(source: str) -> int:
    """1-indexed line of *source*'s only ``assert``."""
    return first_line_where(source, lambda line: line.lstrip().startswith('assert '))


def _uncovered_modules(facts: Mapping[Path, _HatchFacts], modules: Iterable[Path]) -> set[Path]:
    """The *modules* the facts mapping holds no entry for."""
    return set(modules) - facts.keys()


def _joined_report(sections: list[str], explanation: str) -> str | None:
    """The sections, then the shared *explanation*; None when there are none."""
    if not sections:
        return None
    return '\n\n'.join(sections) + '\n\n' + explanation


def _unhatched_default_report(facts: Mapping[Path, _HatchFacts]) -> str | None:
    """One failure text naming every file that asserts a code default off an
    un-isolated bare config, in path order; None when no file does."""
    sections = []
    for source, file_facts in sorted(facts.items()):
        findings = file_facts.default_assertions
        if not findings:
            continue
        lines = '\n'.join(
            f'  {cls or "<module>"}::{test}  line {lineno}  '
            f'{attr} == {literal}'
            for cls, test, lineno, attr, literal in findings
        )
        tests = {(cls, test) for cls, test, _, _, _ in findings}
        sections.append(
            f'{source.name}: {len(tests)} test(s) / {len(findings)} assertion(s) '
            f'assert a CODE DEFAULT off a bare OrchestratorConfig() that is NOT '
            f'isolated from the operational dark-factory-orchestrator.yaml:\n'
            f'{lines}'
        )
    return _joined_report(
        sections,
        'Each of these passes only because the repo does not currently '
        'declare that key. Declaring it — an ordinary ops edit — turns the '
        'test red for a reason that has nothing to do with the change.\n'
        "Blanking ORCH_CONFIG_PATH with setenv('') or removing it with delenv "
        'does not count as isolation: both fall back to a cwd-relative '
        'config.yaml.\n'
        'Remedy: add @pytest.mark.usefixtures("code_default_config") to the '
        'test (or to its class, if every test in the class is defaults-only), '
        'so the assertion means what the test name already claims.',
    )


def _require_full_coverage(facts: Mapping[Path, _HatchFacts]) -> None:
    """Fail as BROKEN, not clean, when the pass missed a collected module."""
    modules = orchestrator_test_modules()
    assert modules, 'orchestrator_test_modules() listed no test module: the sweep is broken, not clean'
    missed = _uncovered_modules(facts, modules)
    assert not missed, (
        f'the tree pass holds no facts for {len(missed)} collected test module(s): '
        f'{sorted(p.name for p in missed)}; the sweep is broken, not clean'
    )


def _sweep(tree_pass: TreePass, report_of: Callable[[Mapping[Path, _HatchFacts]], str | None]) -> None:
    """Check the pass covered the suite, then fail with *report_of*'s report, if any."""
    facts = tree_pass.facts(ANALYSIS)
    _require_full_coverage(facts)
    report = report_of(facts)
    if report is not None:
        pytest.fail(report)


def test_no_unhatched_code_default_assertions(tree_pass: TreePass):
    """No test may assert a package default off an un-isolated bare config.

    See this module's docstring for the incident.  The remedy is one line.
    """
    _sweep(tree_pass, _unhatched_default_report)


#: ``(file name, qualname)`` of the tests whose precondition IS an absent
#: ``ORCH_CONFIG_PATH`` — each checks what happens when no config is named at
#: all, which no re-point to any path could express.
_ABSENT_CONFIG_PATH_IS_THE_PRECONDITION = frozenset({
    ('test_config.py',
     'TestLayeredConfig.test_load_config_raises_when_no_config_and_no_env'),
    ('test_flake_report.py',
     'TestFlakeLedgerCommand.test_no_config_and_no_env_exits_one_with_an_error'),
    ('test_verify_cache_status_cli.py',
     'TestVerifyCacheStatus.test_no_config_and_no_env_exits_one_with_an_error'),
    ('test_eval_task_sampler.py',
     'TestEvalListFixturesCLI.test_needs_no_orchestrator_config'),
    ('test_code_default_hatch_guard.py',
     'TestRequireCodeDefaultConfig.test_fails_when_the_variable_is_unset'),
    ('test_cli_config.py',
     'test_missing_config_exits_1_with_the_error_and_never_runs_the_body'),
    ('test_cli_config.py',
     'test_every_config_loading_command_fails_the_same_way_without_a_config'),
    ('test_cli_config.py',
     'test_a_loader_command_runs_without_a_config_while_it_never_loads_one'),
    ('test_cli_config.py',
     'test_loading_with_no_config_fails_as_pass_config_does'),
    ('test_verify_cache_stage1_report_checks.py', 'TestCli._no_config'),
})


def _cwd_dependent_isolation_report(
    facts: Mapping[Path, _HatchFacts], exempt: Collection[tuple[str, str]],
) -> str | None:
    """One failure text naming every file that blanks or deletes
    ``ORCH_CONFIG_PATH`` outside *exempt* (``(file name, qualname)`` pairs),
    in path order; None when no file does."""
    sections = []
    for source, file_facts in sorted(facts.items()):
        sites = [
            (qualname, lineno, kind)
            for qualname, lineno, kind in file_facts.blanking_sites
            if (source.name, qualname) not in exempt
        ]
        if not sites:
            continue
        lines = '\n'.join(
            f'  {qualname}  line {lineno}  {kind.name}'
            for qualname, lineno, kind in sites
        )
        sections.append(
            f'{source.name}: {len(sites)} site(s) blank or delete ORCH_CONFIG_PATH:\n'
            f'{lines}'
        )
    return _joined_report(
        sections,
        'orchestrator/src/orchestrator/config.py::OrchestratorConfig.'
        'settings_customise_sources maps an empty and an unset ORCH_CONFIG_PATH '
        'alike to a config.yaml relative to the process cwd, so these isolate '
        'only while no such file sits there.\n'
        'Remedy: add @pytest.mark.usefixtures("code_default_config") to the '
        'test and delete the line; or, if the test only loads an explicit path '
        'through load_config/census_config_keys, just delete the line; or, if '
        'the absent variable IS the precondition under test, add an entry to '
        '_ABSENT_CONFIG_PATH_IS_THE_PRECONDITION.',
    )


def test_no_cwd_dependent_config_isolation(tree_pass: TreePass):
    """No test may blank or delete ``ORCH_CONFIG_PATH`` to isolate itself."""
    _sweep(tree_pass, lambda facts: _cwd_dependent_isolation_report(
        facts, _ABSENT_CONFIG_PATH_IS_THE_PRECONDITION,
    ))


_EXEMPTIONS = sorted(_ABSENT_CONFIG_PATH_IS_THE_PRECONDITION)


@pytest.mark.parametrize('file_name, qualname', _EXEMPTIONS,
                         ids=[f'{f}::{q}' for f, q in _EXEMPTIONS])
def test_every_exemption_still_names_a_blanking_site(file_name, qualname, tree_pass: TreePass):
    """A renamed or migrated exemption must not linger as a silent blind spot."""
    source = Path(__file__).resolve().parent / file_name
    assert source.is_file(), f'exempted file {file_name} no longer exists'
    qualnames = {site[0] for site in tree_pass.facts(ANALYSIS)[source].blanking_sites}
    assert qualname in qualnames, (
        f'{file_name}::{qualname} is exempted from '
        f'test_no_cwd_dependent_config_isolation but no longer blanks or '
        f'deletes ORCH_CONFIG_PATH; drop its entry from '
        f'_ABSENT_CONFIG_PATH_IS_THE_PRECONDITION'
    )


# ---------------------------------------------------------------------------
# CONTRACT GUARDS
#
# The premises every repair in this sweep rests on.  All are ratchets: green
# on arrival, red only if a future change breaks the contract.  All are
# behavioural — nothing here asserts on docstring wording, comments or prose.
# ---------------------------------------------------------------------------

#: A probe leaf for the efficacy guard.  Its package default is read live from
#: DEFAULT_CONFIG rather than spelled as a literal, so this guard cannot itself
#: become the landmine it exists to prevent.
_PROBE_SECTION = 'delivered_checks'
_PROBE_LEAF = 'max_checks_per_tick'


def _probe_default() -> int:
    return getattr(getattr(DEFAULT_CONFIG, _PROBE_SECTION), _PROBE_LEAF)


def _probe_value() -> int:
    """Read the probe leaf off a freshly constructed bare config."""
    return getattr(getattr(OrchestratorConfig(), _PROBE_SECTION), _PROBE_LEAF)


@pytest.fixture
def declared_probe_config(monkeypatch, tmp_path) -> Path:
    """Point ORCH_CONFIG_PATH at a yaml DECLARING the probe leaf off-default.

    Returns the yaml's path.  Overrides the autouse ``_isolate_orch_config``
    (which pins the operational dark-factory-orchestrator.yaml); a test that
    also requests ``code_default_config`` must list THIS fixture first so the
    hatch is the last writer of the env var.
    """
    path = tmp_path / 'declared-orchestrator.yaml'
    path.write_text(
        f'{_PROBE_SECTION}:\n  {_PROBE_LEAF}: {_probe_default() + 7}\n'
    )
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(path))
    return path


class TestHatchEfficacy:
    """The hatch really does swap a DECLARED value for the package default.

    This is the load-bearing premise of every repair in task 4481: the
    ``@pytest.mark.usefixtures("code_default_config")`` sites are a repair only
    if the fixture actually defeats the project config layer.  Nothing else in
    the suite pins it.  Measured during planning on three probe keys —
    operational, then declared-off-default, then hatched back to the default.
    """

    def test_a_declared_value_wins_without_the_hatch(self, declared_probe_config):
        """Control leg — proves the probe yaml is actually being read.

        Without it the hatched leg below would pass vacuously if the
        declaration were silently ignored.
        """
        declared = _probe_default() + 7
        assert declared != _probe_default()
        assert _probe_value() == declared, (
            f'a bare OrchestratorConfig() must read the DECLARED value '
            f'{declared} from the project config layer; got {_probe_value()}'
        )

    def test_the_hatch_defeats_a_declared_value(
        self, declared_probe_config, code_default_config,
    ):
        """The hatched leg: the same construction reads the PACKAGE default.

        ``declared_probe_config`` is requested first so ``code_default_config``
        is the last writer of ORCH_CONFIG_PATH.  That ordering is asserted
        outright rather than assumed, so a future change in fixture
        instantiation order fails loudly instead of making this guard vacuous.
        """
        in_effect = Path(os.environ['ORCH_CONFIG_PATH'])
        assert in_effect != declared_probe_config, (
            'fixture ordering regression: code_default_config must be the last '
            'writer of ORCH_CONFIG_PATH, but the declared probe yaml is the '
            'path in effect'
        )
        assert _probe_value() == _probe_default(), (
            f'code_default_config must restore the PACKAGE default '
            f'{_probe_default()}; got {_probe_value()} while '
            f'{declared_probe_config} declared {_probe_default() + 7} — the '
            f'hatch is not defeating the project config layer, so every '
            f'@pytest.mark.usefixtures("code_default_config") in this suite '
            f'is a no-op'
        )


class TestHatchIsNotAutouse:
    """``code_default_config`` must stay OPT-IN.

    Making it autouse is the inversion task 3886 rejected on the record: it
    would strip the operational config from the thousands of tests that
    legitimately read it, turning this sweep's premise into its opposite.
    Asserted off what pytest actually resolves for a test that does NOT ask
    for the hatch, not off prose or pytest internals.
    """

    def test_a_test_that_does_not_ask_for_the_hatch_does_not_get_it(self, request):
        assert 'code_default_config' not in request.fixturenames, (
            'code_default_config must never be autouse — it would re-point '
            'ORCH_CONFIG_PATH at an absent file for the whole suite, stripping '
            'the operational config from every test that legitimately reads it'
        )
        in_effect = Path(os.environ['ORCH_CONFIG_PATH'])
        assert in_effect.name == 'dark-factory-orchestrator.yaml' and in_effect.is_file(), (
            f'an un-hatched test must read the operational config; '
            f'ORCH_CONFIG_PATH is {in_effect}'
        )


class TestRequireCodeDefaultConfig:
    """The helper-side guard admits the hatch's state and refuses every other.

    Helpers that build a defaults-only config call it, so a caller that
    forgets the hatch fails instead of silently reading the operational yaml.
    """

    def test_passes_under_the_hatch(self, code_default_config):
        require_code_default_config()

    def test_fails_on_the_operational_config(self):
        with pytest.raises(pytest.fail.Exception):
            require_code_default_config()

    def test_fails_on_a_repoint_to_an_existing_file(self, declared_probe_config):
        with pytest.raises(pytest.fail.Exception):
            require_code_default_config()

    def test_fails_when_the_variable_is_unset(self, monkeypatch):
        monkeypatch.delenv('ORCH_CONFIG_PATH')
        with pytest.raises(pytest.fail.Exception):
            require_code_default_config()
