"""Delivering an escalation callback on the thread its registrant asked for.

The delivery contract, stated once:

- A subscription without ``deliver_on`` runs its callback inline, on whatever
  thread fired it.
- A subscription with ``deliver_on=<loop>`` runs its callback ON that loop.
  Fired from the loop's own thread, it runs inline. Fired from any other
  thread, it is posted with ``loop.call_soon_threadsafe``, so the firing call
  returns before the callback runs, and callbacks posted from one thread run
  in the order they were fired (FIFO).
- A closed loop cannot take the post. That delivery is dropped with a WARNING
  naming the record and the callback, and :func:`deliver` answers False so the
  caller can count it.
- A callback that raises is logged at WARNING and never propagates, either to
  the firing call or to the loop's exception handler.

A leaf: it imports nothing from the queue, which imports it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

logger = logging.getLogger(__name__)

_Payload = TypeVar('_Payload')


@dataclass(frozen=True)
class Subscription(Generic[_Payload]):
    """A registered callback and the loop it is delivered on, if any."""

    callback: Callable[[_Payload], None]
    deliver_on: asyncio.AbstractEventLoop | None = None


def _qualname(callback: Callable[..., None]) -> str:
    return getattr(callback, '__qualname__', repr(callback))


def _invoke(callback: Callable[[_Payload], None], payload: _Payload, record_id: str) -> None:
    try:
        callback(payload)
    except Exception as e:
        logger.warning(
            'Escalation callback %s failed for %s: %s', _qualname(callback), record_id, e,
        )


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def deliver(subscription: Subscription[_Payload], payload: _Payload, *, record_id: str) -> bool:
    """Deliver *payload*, about record *record_id*, to *subscription* per the module contract.

    Returns False only when the delivery was dropped (a closed loop).
    """
    loop = subscription.deliver_on
    if loop is None or _running_loop() is loop:
        _invoke(subscription.callback, payload, record_id)
        return True
    try:
        loop.call_soon_threadsafe(_invoke, subscription.callback, payload, record_id)
    except RuntimeError as e:
        logger.warning(
            'Dropped escalation callback %s for %s: its loop cannot take it (%s)',
            _qualname(subscription.callback), record_id, e,
        )
        return False
    return True
