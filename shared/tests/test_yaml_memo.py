"""shared.yaml_memo: each distinct YAML file content is parsed once, and every caller gets its own copy."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import yaml

from shared.yaml_memo import load_yaml_file, parsed_yaml_cache_info

_DOCUMENT = 'name: alpha\nlimits:\n  max: 3\nitems:\n  - one\n  - two\n'


def _write(path: Path, text: str) -> Path:
    path.write_text(text)
    return path


def test_a_mapping_file_loads_as_safe_load_of_its_text(tmp_path):
    path = _write(tmp_path / 'doc.yaml', _DOCUMENT)

    assert load_yaml_file(path) == yaml.safe_load(_DOCUMENT)


def test_an_empty_file_loads_as_an_empty_mapping(tmp_path):
    path = _write(tmp_path / 'empty.yaml', '')

    assert load_yaml_file(path) == {}


def test_an_unchanged_file_is_parsed_once_and_each_load_is_a_private_copy(tmp_path):
    path = _write(tmp_path / 'doc.yaml', _DOCUMENT)
    first = load_yaml_file(path)
    hits_before = parsed_yaml_cache_info().hits

    second = load_yaml_file(path)

    assert parsed_yaml_cache_info().hits == hits_before + 1
    assert second == first
    assert second is not first
    first['limits']['max'] = 99
    first['items'].append('three')
    assert second == yaml.safe_load(_DOCUMENT)
    assert load_yaml_file(path) == yaml.safe_load(_DOCUMENT)


def test_a_same_length_rewrite_with_the_old_timestamps_loads_the_new_content(tmp_path):
    path = _write(tmp_path / 'doc.yaml', 'max_per_module: 1\n')
    assert load_yaml_file(path) == {'max_per_module': 1}
    stamp = os.stat(path)

    path.write_text('max_per_module: 2\n')
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))

    assert os.stat(path).st_size == stamp.st_size
    assert load_yaml_file(path) == {'max_per_module': 2}


def test_a_malformed_file_names_its_path_and_is_never_cached(tmp_path):
    path = _write(tmp_path / 'broken.yaml', 'key: [unclosed\n')

    with pytest.raises(yaml.YAMLError) as first:
        load_yaml_file(path)
    hits_before = parsed_yaml_cache_info().hits
    with pytest.raises(yaml.YAMLError) as second:
        load_yaml_file(path)

    assert str(path) in str(first.value)
    assert str(path) in str(second.value)
    assert parsed_yaml_cache_info().hits == hits_before


def test_the_same_bytes_at_two_paths_both_load(tmp_path):
    left = _write(tmp_path / 'left.yaml', _DOCUMENT)
    right = _write(tmp_path / 'right.yaml', _DOCUMENT)

    assert load_yaml_file(left) == yaml.safe_load(_DOCUMENT)
    assert load_yaml_file(right) == yaml.safe_load(_DOCUMENT)
