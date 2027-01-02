from functools import partial, reduce
from operator import add
from os import environ, process_cpu_count
from pathlib import Path
from typing import Final, Never

from std import blocking
from std.capabilities import retry
from std.consumers import NoMatch
from std.effect import Effect, Scope, Steps, do, settled
from std.files import Held, exclusive
from std.result import Err, Ok, Result
from std.schedule import Spaced

_wait_for_slots: Final = retry(on=NoMatch)[Spaced(seconds=0.05)]


def _slot_folder() -> Path:
    cache = environ.get("XDG_CACHE_HOME")
    root = Path(cache) if cache else Path.home() / ".cache"
    folder = root / "standards" / "slots"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    return folder


def _machine_cores() -> int:
    return process_cpu_count() or 1


def _available_count(error: Held | OSError) -> int:
    match error:
        case Held():
            return 0
        case _:
            raise error


@do
def _reserved(slot: Path) -> Steps[int, Held | OSError, Scope]:
    yield from (slot >> exclusive(wait=False))
    return 1


def _taken(slot: Path) -> Effect[int, Never, Scope]:
    return _reserved(slot) | _available_count


def _one_more(
    held: int,
    *,
    slot: Path,
    wanted: int,
) -> Effect[int, Never, Scope]:
    if held >= wanted:
        return settled(Ok(held))
    return _taken(slot) >> partial(add, held)


def _held(
    found: Effect[int, Never, Scope],
    slot: Path,
    *,
    wanted: int,
) -> Effect[int, Never, Scope]:
    return found >> partial(_one_more, slot=slot, wanted=wanted)


def _scanned(
    folder: Path,
    *,
    size: int,
    wanted: int,
) -> Effect[int, Never, Scope]:
    slots = (folder / str(index) for index in range(size))
    none_held = settled(Ok(0))
    return reduce(partial(_held, wanted=wanted), slots, none_held)


def _nonempty(held: int) -> Result[int, NoMatch]:
    return Ok(held) if held else Err(NoMatch())


def _unbounded_schedule_ended(miss: NoMatch) -> Never:
    raise AssertionError(miss)


@do
def held_slots(
    *,
    at_most: int | None,
    wait: bool = False,
) -> Steps[int, Never, Scope]:
    folder = yield from blocking.call(_slot_folder)
    size = _machine_cores()
    scan = _scanned(
        folder, size=size, wanted=at_most if at_most is not None else size
    )
    if wait:
        slots = yield from _wait_for_slots(scan >> _nonempty).failing_as(
            _unbounded_schedule_ended
        )
        return slots
    slots = yield from scan
    return slots
