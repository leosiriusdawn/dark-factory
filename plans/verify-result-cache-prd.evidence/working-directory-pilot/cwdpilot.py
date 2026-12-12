"""Scratch pilot: every test starts with its working folder in its own temp dir, so child processes
inherit a temp cwd. Also restricts the run to the node ids listed in DF_PILOT_ONLY (repo-relative, '::' as ':')."""
import os
import pytest

if os.environ.get('DF_PILOT_CHDIR') == '1':
    @pytest.fixture(autouse=True)
    def _df_pilot_cwd_in_tmp(tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)

@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    only = os.environ.get('DF_PILOT_ONLY')
    if not only:
        return
    prefix = os.environ.get('DF_PILOT_PREFIX', '')
    with open(only, encoding='utf-8') as fh:
        wanted = {line.strip() for line in fh if line.strip()}
    kept = [i for i in items if (prefix + i.nodeid).replace('::', ':') in wanted]
    dropped = [i for i in items if (prefix + i.nodeid).replace('::', ':') not in wanted]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = kept
