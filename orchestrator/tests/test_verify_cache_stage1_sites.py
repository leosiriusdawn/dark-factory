"""How the stage-1 report writes an observed df Site, the one text Tables 1 and 2 share."""

from __future__ import annotations

from df_observation_file import FunctionId, ModuleOwner, PackageOwner

from orchestrator.verify_cache.defect_filing import CodeSite
from orchestrator.verify_cache.stage1.sites import site_text


def test_a_function_is_written_as_its_path_and_qualname_which_is_its_code_site_anchor() -> None:
    text = site_text(FunctionId('orchestrator/src/orchestrator/x.py', 'Thing.read', 10))
    assert text == 'orchestrator/src/orchestrator/x.py::Thing.read'
    assert CodeSite(text).anchor == text


def test_a_module_is_written_as_its_path_which_is_its_code_site_anchor() -> None:
    text = site_text(ModuleOwner('orchestrator/src/orchestrator/conf.py', None))
    assert text == 'orchestrator/src/orchestrator/conf.py'
    assert CodeSite(text).anchor == text


def test_a_library_package_is_written_by_its_import_name() -> None:
    assert site_text(PackageOwner('yaml')) == 'library package yaml'
