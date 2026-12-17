"""How the stage-1 report writes an observed df Site."""

from __future__ import annotations

from df_observation_file import FunctionId, ModuleOwner, PackageOwner, Site


def site_text(site: Site) -> str:
    match site:
        case FunctionId(path=path, qualname=qualname):
            return f'{path}::{qualname}'
        case ModuleOwner(path=path):
            return path
        case PackageOwner(name=name):
            return f'library package {name}'
