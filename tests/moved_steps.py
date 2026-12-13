from collections.abc import Callable
from enum import Enum, StrEnum, auto
from functools import partial, wraps
from os import getpid
from pathlib import Path
from typing import Final, Never, final, override

from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect, Steps, collected, do, effect, settled
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run

WORK: Final = 500_000
PROC_STAT: Final = Path("/proc/self/stat")


class Place(Enum):
    MOVED = auto()
    IN_PLACE = auto()


@final
@record
class Report:
    where: Place
    items: FrozenList[int]
    table: FrozenOrderedDict[str, int]


@final
@record
class Cancelling:
    ended: str
    killed: int
    following: FrozenList[Place]
    replaced: bool


@final
@record
class Replaced:
    following: Place
    later: Place
    killed_gone: bool


def worked(size: int) -> int:
    return sum(number * number for number in range(size))


def placed(pid: int, *, main: int) -> Place:
    return Place.MOVED if pid != main else Place.IN_PLACE


def where_quickly(main: int) -> Place:
    return placed(getpid(), main=main)


def where(main: int) -> Place:
    _ = worked(WORK)
    return where_quickly(main)


def where_and_worked(main: int) -> Result[tuple[Place, int], Never]:
    found = worked(WORK)
    return Ok((where_quickly(main), found))


def where_as_result(main: int) -> Result[Place, str]:
    return Ok(where(main))


def reported(main: int) -> Report:
    return Report(
        where=where(main),
        items=FrozenList((1, 2)),
        table=FrozenOrderedDict((("b", 1), ("a", 2))),
    )


def reported_ok(main: int) -> Result[Report, Report]:
    return Ok(reported(main))


def reported_err(main: int) -> Result[Report, Report]:
    return Err(reported(main))


def raised(main: int) -> Place:
    raise ValueError(where(main))


def nested(main: int) -> Place:
    found = where(main)
    _ = run(settled(Ok(main)))
    return found


def worker_pid(main: int) -> int:
    _ = where(main)
    return getpid()


def made_later(main: int) -> Callable[[], Place]:
    found = where(main)
    return lambda: found


def where_later(main: int) -> Effect[Place, Never]:
    return settled(Ok(where(main)))


def where_maybe_later(main: int) -> Result[Place, str] | Effect[Place, str]:
    return settled(Ok(where(main)))


@effect
async def where_awaited(main: int) -> Result[Place, Never]:
    found: Result[Place, Never] = Ok(where(main))
    return await found


@do
def where_stepped(main: int) -> Steps[Place, Never]:
    found = yield from where_later(main)
    return found


def logged[**P, T](work: Callable[P, T]) -> Callable[P, T]:
    @wraps(work)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        return work(*args, **kwargs)

    return wrapped


@logged
def where_logged(main: int) -> Place:
    return where(main)


@logged
def where_logged_later(main: int) -> Effect[Place, Never]:
    return where_later(main)


def closure(size: int) -> Callable[[int], Place]:
    def inner(main: int) -> Place:
        _ = worked(size)
        return where_quickly(main)

    return inner


@final
@record
class Locator:
    size: int

    def where(self, main: int) -> Place:
        _ = worked(self.size)
        return where_quickly(main)


@final
@record
class Working:
    size: int

    def __len__(self) -> int:
        _ = worked(self.size)
        return getpid()


class Pid(StrEnum):
    OF_THE_CALLER = auto()

    @override
    def __repr__(self) -> str:
        _ = worked(WORK)
        return str(getpid())


def stat_pid(stat: str) -> int:
    pid, *_ = stat.split()
    return int(pid)


@do
def pid_after_reading(large: Path) -> Steps[int, Never]:
    reading = settled(Ok(large)) >> Path.read_text
    _ = yield from collected((reading,) * 3, at_once=1)
    return (yield from settled(Ok(PROC_STAT)) >> Path.read_text >> stat_pid)


def moving(main: int) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    return FrozenOrderedDict(
        (name, start >> step)
        for name, step in (
            ("returns a result", where_as_result),
            ("returns a plain value", where),
            ("partial", partial(where)),
            ("partial of a partial", partial(partial(where_as_result))),
            ("bound method", Locator(size=WORK).where),
            ("wrapper of a plain step", where_logged),
        )
    )


def staying(
    main: int, *, large: Path
) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    working = Working(size=WORK)
    steps = FrozenOrderedDict[str, Callable[[int], object]]((
        ("returns an effect", where_later),
        ("returns a result or an effect", where_maybe_later),
        ("effect decorator", where_awaited),
        ("effect do", where_stepped),
        ("wrapper of an effect step", where_logged_later),
        ("partial of an effect step", partial(where_later)),
        ("lambda", lambda given: where(given) if given else Place.IN_PLACE),
        ("closure", closure(WORK)),
        ("fast step", where_quickly),
    ))
    return FrozenOrderedDict((
        *((name, start >> step) for name, step in steps.items()),
        ("builtin", settled(Ok(working)) >> len >> partial(placed, main=main)),
        (
            "standard library",
            pid_after_reading(large) >> partial(placed, main=main),
        ),
    ))
