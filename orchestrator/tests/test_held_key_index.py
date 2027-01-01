"""HeldKeyIndex finds exactly the tasks whose held keys conflict, by ``shared.locking.modules_conflict``."""

from __future__ import annotations

import random

import pytest
from shared.locking import modules_conflict

from orchestrator.held_key_index import HeldKeyIndex

NOTHING: frozenset[str] = frozenset()

_WALK_TASKS = ('1', '2', '3', '4')
_WALK_STEPS = 40
#: Chosen to collide: string prefixes that are not path prefixes, a file name, and the empty segment.
_SEGMENTS = ('a', 'b', 'bc', 'ab', 'd.py', '')


def _random_key(rng: random.Random) -> str:
    return '/'.join(rng.choices(_SEGMENTS, k=rng.randint(1, 4)))


def _next_keys(rng: random.Random, current: frozenset[str]) -> frozenset[str]:
    """The task's next key set: nothing, some of what it has, or a fresh draw that may keep some of it."""
    change = rng.choice(('drop_all', 'narrow', 'redraw', 'widen'))
    if change == 'drop_all':
        return NOTHING
    kept = frozenset(key for key in sorted(current) if rng.random() < 0.5)
    if change == 'narrow':
        return kept
    drawn = frozenset(_random_key(rng) for _ in range(rng.randint(1, 4)))
    return drawn | (current if change == 'widen' else kept)


@pytest.mark.parametrize('seed', range(40))
def test_the_index_agrees_with_modules_conflict_after_every_rewrite(seed: int) -> None:
    rng = random.Random(seed)
    index = HeldKeyIndex()
    held: dict[str, frozenset[str]] = dict.fromkeys(_WALK_TASKS, NOTHING)

    for step in range(_WALK_STEPS):
        task = rng.choice(_WALK_TASKS)
        after = _next_keys(rng, held[task])
        index.rewrite(task, before=held[task], after=after)
        held[task] = after

        probes = {_random_key(rng) for _ in range(20)}.union(*held.values())
        for probe in sorted(probes):
            expected = {
                holder for holder, keys in held.items() if any(modules_conflict(key, probe) for key in keys)
            }
            assert index.holders_conflicting_with(probe) == expected, (
                f'seed {seed} step {step} probe {probe!r}: held {held}'
            )


@pytest.mark.parametrize(('held_key', 'probe', 'conflicts'), [
    pytest.param('a/b', 'a/b', True, id='equal'),
    pytest.param('a/b', 'a/b/x.py', True, id='file-under-a-held-directory'),
    pytest.param('a/b/x.py', 'a/b', True, id='directory-over-a-held-file'),
    pytest.param('a', 'a/b/x.py', True, id='under-a-held-grandparent'),
    pytest.param('a/b/x.py', 'a', True, id='grandparent-of-a-held-file'),
    pytest.param('a/b', 'a/bc', False, id='held-is-a-string-prefix-only'),
    pytest.param('a/bc', 'a/b', False, id='probe-is-a-string-prefix-only'),
    pytest.param('a', 'ab', False, id='first-segment-is-a-string-prefix-only'),
    pytest.param('a/b', 'a/c', False, id='siblings'),
])
def test_a_named_pair(held_key: str, probe: str, conflicts: bool) -> None:
    index = HeldKeyIndex()
    index.rewrite('holder', before=NOTHING, after=frozenset({held_key}))

    assert index.holders_conflicting_with(probe) == ({'holder'} if conflicts else set())


def test_a_task_is_found_at_a_directory_until_it_drops_its_last_key_below_it() -> None:
    both, one = frozenset({'a/b/x.py', 'a/b/y.py'}), frozenset({'a/b/y.py'})
    index = HeldKeyIndex()
    index.rewrite('holder', before=NOTHING, after=both)

    index.rewrite('holder', before=both, after=one)
    assert index.holders_conflicting_with('a/b') == {'holder'}

    index.rewrite('holder', before=one, after=NOTHING)
    assert index.holders_conflicting_with('a/b') == set()


def test_one_of_two_holders_of_a_key_dropping_it_leaves_the_other() -> None:
    key = frozenset({'a/b'})
    index = HeldKeyIndex()
    index.rewrite('leaver', before=NOTHING, after=key)
    index.rewrite('stayer', before=NOTHING, after=key)

    index.rewrite('leaver', before=key, after=NOTHING)

    assert index.holders_conflicting_with('a/b') == {'stayer'}
    assert index.holders_conflicting_with('a') == {'stayer'}


def test_dropping_a_key_the_index_lacks_for_that_task_names_both() -> None:
    index = HeldKeyIndex()
    index.rewrite('other', before=NOTHING, after=frozenset({'a/b'}))

    with pytest.raises(ValueError, match=r"'holder'.*'a/b'"):
        index.rewrite('holder', before=frozenset({'a/b'}), after=NOTHING)


#: One set for both cases below: whichever key it yields first, one case holds that key.
_BOTH_DROPPED = frozenset({'a/b', 'x/y'})


@pytest.mark.parametrize('held_key', sorted(_BOTH_DROPPED))
def test_a_refused_rewrite_changes_nothing(held_key: str) -> None:
    index = HeldKeyIndex()
    index.rewrite('holder', before=NOTHING, after=frozenset({held_key}))

    with pytest.raises(ValueError):
        index.rewrite('holder', before=_BOTH_DROPPED, after=frozenset({'z'}))

    assert index.holders_conflicting_with(held_key) == {'holder'}
    assert index.holders_conflicting_with('z') == set()
