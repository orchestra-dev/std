from asyncio import Event
from collections.abc import Awaitable
from contextvars import ContextVar
from typing import Final

_spare: Final[ContextVar[Event | None]] = ContextVar("read_lane", default=None)


async def with_read_budget[T](work: Awaitable[T], /) -> T:
    with _spare.set(Event()):
        return await work


def take_read_lane() -> Event | None:
    lane = _spare.get()
    if lane is None or lane.is_set():
        return None
    lane.set()
    return lane
