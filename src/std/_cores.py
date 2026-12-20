from asyncio import sleep
from functools import partial, reduce
from operator import add
from os import getuid, process_cpu_count
from pathlib import Path
from tempfile import gettempdir
from typing import Final, Never

from std import _blocking
from std.effect import Effect, Scope, Steps, do, settled
from std.files import Held, exclusive
from std.result import Ok, Result, value

_poll_seconds: Final = 0.05


def _slot_folder() -> Path:
    return Path(gettempdir()) / f"std-cores-{getuid()}"


def _machine_cores() -> int:
    return process_cpu_count() or 1


def _available_count(error: Held | OSError) -> int:
    if isinstance(error, Held):
        return 0
    raise error


@do
def _reserved(slot: Path) -> Steps[int, Held | OSError, Scope]:
    yield from (slot >> exclusive(wait=False))
    return 1


def _taken(slot: Path) -> Effect[int, Never, Scope]:
    return _reserved(slot) | _available_count


def _one_more(
    held: int, *, slot: Path, wanted: int
) -> Effect[int, Never, Scope]:
    if held >= wanted:
        return settled(Ok(held))
    return _taken(slot) >> partial(add, held)


def _held(
    found: Effect[int, Never, Scope], slot: Path, *, wanted: int
) -> Effect[int, Never, Scope]:
    return found >> partial(_one_more, slot=slot, wanted=wanted)


def _scanned(
    folder: Path, *, size: int, wanted: int
) -> Effect[int, Never, Scope]:
    slots = (folder / str(index) for index in range(size))
    return reduce(partial(_held, wanted=wanted), slots, settled(Ok(0)))


async def _waited(scan: Effect[int, Never, Scope]) -> Result[int, Never]:
    while True:
        found = await scan
        if value(found):
            return found
        await sleep(_poll_seconds)


@do
def held_slots(
    *, at_most: int | None, wait: bool = False
) -> Steps[int, Never, Scope]:
    folder = _slot_folder()
    made = partial(folder.mkdir, mode=0o700, parents=True, exist_ok=True)
    yield from _blocking.call(made)
    size = _machine_cores()
    scan = _scanned(
        folder, size=size, wanted=at_most if at_most is not None else size
    )
    if wait:
        return (yield from Effect[int, Never, Scope](partial(_waited, scan)))
    return (yield from scan)
