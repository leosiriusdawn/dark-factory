"""How a pytest node id is spelled in a junit report."""

from __future__ import annotations

from collections.abc import Collection

__all__ = [
    'junit_classname_under',
    'junit_container',
    'junit_dotted_path',
    'junit_id_container',
    'junit_spelling',
]


def junit_dotted_path(path: str) -> str:
    """A node id's file *path* as a junit classname spells it.

    The path half of ``_pytest/junitxml.py::mangle_test_address``.
    """
    return path.replace('/', '.').removesuffix('.py')


def junit_spelling(node_id: str) -> str:
    """*node_id* as ``verify.py::_junit_testcase_id`` spells its testcase, when the rootdir is the id's root.

    Mirrors ``_pytest/junitxml.py::mangle_test_address``.
    """
    path, bracket, params = node_id.partition('[')
    names = path.split('::')
    names[0] = junit_dotted_path(names[0])
    names[-1] += bracket + params
    return f"{'.'.join(names[:-1])}::{names[-1]}"


def junit_container(node_id: str) -> str:
    """The junit classname of *node_id* read as a module or class, when the rootdir is the id's root."""
    path, *names = node_id.partition('[')[0].split('::')
    return '.'.join([junit_dotted_path(path), *names])


def junit_id_container(junit_id: str) -> str:
    """A report's testcase id in :func:`junit_container`'s form, so the two compare whatever the parameters.

    An id owned by a file path is a whole file that never ran: pytest writes no
    classname for one, and under junit_family=xunit1 it writes the file instead.
    """
    owner, _, name = junit_id.partition('[')[0].partition('::')
    if owner.endswith('.py'):
        return junit_dotted_path(owner)
    return f'{owner}.{name}' if name else owner


def junit_classname_under(classname: str, containers: Collection[str]) -> bool:
    return any(classname == container or classname.startswith(f'{container}.') for container in containers)
