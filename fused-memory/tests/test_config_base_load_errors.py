"""A base config.yaml that cannot be decoded fails as the documented RuntimeError.

fused_memory/config/schema.py::YamlSettingsSource._load_base reads the base
config.yaml through a strict UTF-8 text handle. Bytes that are not UTF-8 fail
in the codec, before YAML ever sees them, as a UnicodeDecodeError: a
ValueError, not a YAMLError or OSError. The base reader's contract is one
RuntimeError naming the file for every file-level failure, as the overlay
reader (fused_memory/config/overlay.py::_read) already maps the same error.
"""

from __future__ import annotations

import pytest
from pydantic_settings import BaseSettings

from fused_memory.config.schema import YamlSettingsSource


class _Settings(BaseSettings):
    pass


@pytest.mark.defect('review:14109:43497168022c')
def test_a_config_yaml_that_is_not_utf8_fails_as_the_load_runtime_error(tmp_path):
    config_file = tmp_path / 'not-utf8.yaml'
    config_file.write_bytes(b'\xff\xfe')
    source = YamlSettingsSource(_Settings, config_path=config_file)

    with pytest.raises(RuntimeError, match='Failed to load configuration') as exc_info:
        source()

    assert str(config_file) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, UnicodeDecodeError)
