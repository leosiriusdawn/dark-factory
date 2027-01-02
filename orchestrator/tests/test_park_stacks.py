"""ParkStacks finds exactly the parks a scan of every stack would, by ``shared.locking.modules_conflict``."""

from __future__ import annotations

import random

import pytest
from shared.locking import modules_conflict

from orchestrator.park_stacks import ParkEntry, ParkStacks

LOW = ParkEntry('low', 3)
HIGH = ParkEntry('high', 1)

_WALK_OWNERS = ('1', '2', '3', '4', '5')
_WALK_RANKS = (-2, -1, 0, 1, 2)
_WALK_STEPS = 40
#: Chosen to collide: string prefixes that are not path prefixes, a file name, and the empty segment.
_SEGMENTS = ('a', 'b', 'bc', 'ab', 'd.py', '')

#: What the stacks must equal: a key with no entries is absent, and the dict's order is the expected order.
Model = dict[str, list[ParkEntry]]


def _random_key(rng: random.Random) -> str:
    return '/'.join(rng.choices(_SEGMENTS, k=rng.randint(1, 4)))


def _random_write(rng: random.Random, model: Model) -> tuple[str, list[ParkEntry]]:
    """A key and its next stack: one entry more, one owner's entries fewer, or nothing."""
    change = rng.choice(('push', 'push', 'push', 'drop_owner', 'empty'))
    parked = list(model)
    key = rng.choice(parked) if parked and rng.random() < 0.6 else _random_key(rng)
    stack = model.get(key, [])
    if change == 'push':
        return key, [*stack, ParkEntry(rng.choice(_WALK_OWNERS), rng.choice(_WALK_RANKS))]
    if change == 'drop_owner' and stack:
        leaver = rng.choice(stack).owner
        return key, [entry for entry in stack if entry.owner != leaver]
    return key, []


def _conflicting_tops(model: Model, probe: str) -> list[tuple[str, ParkEntry]]:
    return [(key, stack[-1]) for key, stack in model.items() if modules_conflict(key, probe)]


def _ranks_of(model: Model, owner: str) -> dict[str, int]:
    ranks = {key: [entry.rank for entry in stack if entry.owner == owner] for key, stack in model.items()}
    return {key: min(found) for key, found in ranks.items() if found}


@pytest.mark.parametrize('seed', range(40))
def test_every_lookup_agrees_with_a_scan_after_every_write(seed: int) -> None:
    rng = random.Random(seed)
    parks = ParkStacks()
    model: Model = {}

    for step in range(_WALK_STEPS):
        key, stack = _random_write(rng, model)
        parks.write(key, stack)
        if stack:
            model[key] = stack
        else:
            model.pop(key, None)

        where = f'seed {seed} step {step}'
        assert list(parks.items()) == [(key, tuple(stack)) for key, stack in model.items()], where
        for probe in sorted({_random_key(rng) for _ in range(20)}.union(model)):
            assert parks.conflicting_tops(probe) == _conflicting_tops(model, probe), (
                f'{where} probe {probe!r}: parked {model}'
            )
            assert parks.stack(probe) == tuple(model.get(probe, ())), f'{where} probe {probe!r}'
        for owner in (*_WALK_OWNERS, 'never-parks'):
            assert dict(parks.ranks_of(owner)) == _ranks_of(model, owner), (
                f'{where} owner {owner!r}: parked {model}'
            )


@pytest.mark.parametrize(('parked', 'probe', 'found'), [
    pytest.param('a/b', 'a/b/x.py', True, id='file-under-a-parked-directory'),
    pytest.param('a/b', 'a', True, id='parent-of-a-parked-key'),
    pytest.param('a/b', 'a/bc', False, id='parked-is-a-string-prefix-only'),
    pytest.param('a/bc', 'a/b', False, id='probe-is-a-string-prefix-only'),
])
def test_a_named_pair(parked: str, probe: str, found: bool) -> None:
    parks = ParkStacks()
    parks.write(parked, [LOW])

    assert parks.conflicting_tops(probe) == ([(parked, LOW)] if found else [])


def test_only_the_top_conflicts_but_a_buried_owner_keeps_its_rank() -> None:
    parks = ParkStacks()
    parks.write('a/b', [LOW, HIGH])

    assert parks.conflicting_tops('a/b') == [('a/b', HIGH)]
    assert dict(parks.ranks_of('low')) == {'a/b': LOW.rank}


def test_a_key_parked_again_comes_last_and_a_rewritten_key_keeps_its_place() -> None:
    parks = ParkStacks()
    for key in ('a/1', 'a/2', 'a/3'):
        parks.write(key, [LOW])

    parks.write('a/1', [])
    parks.write('a/1', [LOW])
    parks.write('a/2', [LOW, HIGH])

    assert [key for key, _stack in parks.items()] == ['a/2', 'a/3', 'a/1']
    assert parks.conflicting_tops('a') == [('a/2', HIGH), ('a/3', LOW), ('a/1', LOW)]


def test_emptying_a_key_that_has_no_stack_changes_nothing() -> None:
    parks = ParkStacks()
    parks.write('a/b', [LOW])

    parks.write('x', [])

    assert list(parks.items()) == [('a/b', (LOW,))]
    assert parks.conflicting_tops('x') == []


def test_an_owner_with_two_entries_on_a_key_has_the_better_rank_until_that_entry_goes() -> None:
    tier, pin = ParkEntry('owner', 2), ParkEntry('owner', -1)
    parks = ParkStacks()

    parks.write('a/b', [tier, pin])
    assert dict(parks.ranks_of('owner')) == {'a/b': -1}

    parks.write('a/b', [tier])
    assert dict(parks.ranks_of('owner')) == {'a/b': 2}
