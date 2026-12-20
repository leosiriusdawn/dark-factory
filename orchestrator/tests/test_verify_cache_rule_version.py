"""INV-1 pin of the verify cache's closure rule and reporting key: what the source model names and hashes, what the
closure reaches, and how the reporting key composes them.

Every figure the report prints carries RULE_VERSION (I17), so a change to the rule must bump it. This module
hashes a corpus through the whole rule and compares the result with an append-only history (task 13307).
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

from _verify_cache_source_fixtures import MemoryTree, dedent_source

from orchestrator.verify_cache.definition_graph import StartSet, build_graph, closure
from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_cache.report_key import (
    Access,
    AccessKind,
    KeyObservation,
    ObservedCode,
    WidestKey,
    reporting_key,
)
from orchestrator.verify_cache.source_model import RULE_VERSION, fallback_places, model, to_wire

RULE_HISTORY: dict[int, str] = {
    1: 'f4510ae0a531c5e0e500e735060a2b81dac7a799f2cbbcc39e2641b42b465fbc',
    2: 'c69c4d1a9d385f938e3885d5c9ffdd2ec59a4c057edd30aba92d7fa9985e405c',
}

_CORPUS = dedent_source(
    '''
    """Every statement kind, cut, reference, import, guard, scope and fall-back reason."""
    import importlib
    import os.path as osp
    import pkg.sub.leaf
    from . import sibling
    from .. parent import Base as ParentBase, helper
    from . stars import *
    from typing import TYPE_CHECKING
    import typing

    if TYPE_CHECKING:
        from heavy import Heavy
    elif typing.TYPE_CHECKING:
        import never
    else:
        import runtime_only

    try:
        import fast
    except ImportError:
        fast = None

    X: int = osp.join('a', 'b')
    Y = Z = [i * 2 for i in range(3)]
    a, (b, *c) = 1, (2, 3, 4)
    bare: 'Forward'
    type Alias = list[int]
    counter = 0
    counter += 1
    registry = {}
    registry['k'] = sibling.value
    del a
    assert X
    NAMES = globals()
    SCOPE = locals()
    square = lambda n: n * n
    gen = (n for n in range(3) if n)


    @decorate(arg=helper)
    class Model(ParentBase, metaclass=Meta):
        """A model."""

        field: Heavy = None
        other = vars()

        def method(self, name: str = DEFAULT) -> pkg.sub.leaf.Out:
            """Doc."""
            global counter
            counter = getattr(self, name)
            hasattr(self, name)
            setattr(self, name, 1)
            delattr(self, name)
            self.__dict__['x'] = eval(name)
            exec(name)
            importlib.import_module(name)
            __import__(name)
            return [lambda q: q + outer for outer in range(2)]

        @property
        def prop(self):
            return 1

        @prop.setter
        def prop(self, value):
            self._value = value

        class Inner:
            def deep(self):
                def innermost():
                    import local_mod
                    return local_mod.thing.attr
                return innermost


    async def coroutine(*args, **kwargs):
        async with ctx() as handle:
            async for item in handle:
                match item:
                    case {'k': kv, **rest}:
                        return kv, rest
                    case [first, *others]:
                        return first, others
                    case Point(x=px) as whole:
                        return px, whole
        return (walrus := compute())


    if counter:
        def conditional():
            return pkg.sub.leaf.value


    def __getattr__(name):
        raise AttributeError(name)
    '''
)

_UNPARSABLE = b'def broken(:\n'

_TREE_FILES: dict[str, bytes] = {
    'tests/test_flow.py': dedent_source(
        '''
        import app.service
        import app.side
        from app import api
        from app.shadow import landings

        def test_flow():
            from app.lazy import thing
            import app.api
            import app.local_side
            return app.service.run(), api.CALL, thing, app.api.CALL, landings()
        '''
    ),
    'tests/conftest.py': b'from app.fixtures import fixture_value\nimport app.broken\n',
    'app/__init__.py': b'',
    'app/api.py': b'from app.core import CALL\n',
    'app/core.py': b'CALL = 1\nOTHER = 2\n',
    'app/service.py': dedent_source(
        '''
        import app.registry as registry
        from app.models import Record

        def run():
            registry.add(Record)
            return Record(), registry
        '''
    ),
    'app/registry.py': b'ENTRIES = []\n\ndef add(x):\n    ENTRIES.append(x)\n',
    'app/models.py': dedent_source(
        '''
        from dataclasses import dataclass
        from app.missing_source import Unbound

        @dataclass
        class Record:
            value: int = 0

            def __post_init__(self):
                return Unbound(self.value)
        '''
    ),
    'app/missing_source.py': b'Bound = 1\n',
    'app/lazy.py': b'def __getattr__(name):\n    raise AttributeError(name)\n',
    'app/fixtures.py': b'fixture_value = globals()\n',
    'app/loaded.py': b'import app.core\nREADY = app.core.OTHER\nprint(vars())\n',
    'app/broken.py': _UNPARSABLE,
    'app/plugins/__init__.py': b'',
    'app/plugins/hook.py': b'HOOK = 1\n',
    'app/wiring.py': b'import app.plugins.hook\n\ndef wire():\n    return inspect_members(app)\n',
    'app/side.py': b'REGISTRY = []\nREGISTRY.append(1)\n',
    'app/local_side.py': b'print(1)\n',
    'app/shadow/__init__.py': b'from .landings import landings\nlandings = wrap(landings)\n',
    'app/shadow/landings.py': b'def landings():\n    return 1\n',
    'app/registrar.py': b'import app.hooks as hooks\n\ndef register_all():\n    return list(vars(hooks))\n',
    'app/hooks.py': dedent_source(
        '''
        from dataclasses import dataclass

        @dataclass
        class Hook:
            name: str = ''

            def __post_init__(self):
                from app.validators import check
                check(self.name)

        DEFAULT = Hook()
        '''
    ),
    'app/validators.py': b'def check(v):\n    return v\n',
    'app/data/settings.json': b'{"mode": "pinned"}\n',
}

_GITLINKS = {'vendor/lib': '0123456789abcdef0123456789abcdef01234567'}

_START = StartSet(
    executed={
        'tests/test_flow.py': frozenset({'test_flow'}),
        'app/service.py': frozenset({'run'}),
        'app/wiring.py': frozenset({'wire'}),
        'app/registrar.py': frozenset({'register_all'}),
    },
    whole=frozenset({'tests/test_flow.py', 'tests/conftest.py'}),
    loads_started=frozenset({'app/loaded.py'}),
    ran_at_load={
        'app/models.py': frozenset({'Record.__post_init__'}),
        'app/hooks.py': frozenset({'Hook.__post_init__'}),
    },
)



def _observed(codes: dict[str, frozenset[str]]) -> frozenset[ObservedCode]:
    return frozenset(ObservedCode(path, qualname) for path, qualnames in codes.items() for qualname in qualnames)


_OBSERVATION = KeyObservation(
    test_file='tests/test_flow.py',
    executed=_observed(dict(_START.executed)) | {
        ObservedCode('app/service.py', 'run.<locals>.<lambda>'),
        ObservedCode('app/models.py', 'Record'),
    },
    ran_at_load=_observed(dict(_START.ran_at_load)),
    loads_started=_START.loads_started,
    accesses=frozenset({
        Access(AccessKind.READ, 'app/data/settings.json'),
        Access(AccessKind.LISTING, 'app'),
        Access(AccessKind.LISTING, ''),
        Access(AccessKind.READ, 'vendor/lib/README'),
    }),
    worker_loaded=frozenset({'app/__init__.py', 'app/core.py', 'app/hooks.py', 'app/gone.py'}),
)


def rule_digest(scratch: Path) -> str:
    corpus = model(_CORPUS)
    tree = MemoryTree(_TREE_FILES, _GITLINKS)
    graph = build_graph(tree.tree, tree, PartStore(scratch / 'parts.db'), now=datetime(2026, 12, 9, tzinfo=UTC))
    result = closure(graph, _START)
    document = [
        to_wire(corpus),
        to_wire(model(_UNPARSABLE)),
        [[p.path, p.qualname, p.reason.value] for p in fallback_places(corpus, 'corpus.py')],
        [[i.kind.value, i.path, i.name, i.digest] for i in sorted(result.items)],
        [[p.path, p.qualname, p.reason.value] for p in sorted(result.places)],
        [reporting_key(_OBSERVATION, graph, tree, widest) for widest in (None, WidestKey.WORKER, WidestKey.IMPORTS)],
    ]
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def test_the_rule_matches_its_recorded_version(tmp_path: Path) -> None:
    digest = rule_digest(tmp_path)
    assert RULE_HISTORY.get(RULE_VERSION) == digest, (
        f'what the source model names or hashes, what the closure reaches, or how the reporting key composes '
        f'them changed (digest {digest}): '
        'bump RULE_VERSION in verify_cache/source_model.py and add an entry to RULE_HISTORY; '
        'never edit an existing entry'
    )


def test_the_history_ends_at_the_current_version_with_distinct_digests() -> None:
    assert max(RULE_HISTORY) == RULE_VERSION
    assert len(set(RULE_HISTORY.values())) == len(RULE_HISTORY)
