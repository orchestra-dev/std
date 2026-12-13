from collections.abc import Callable
from enum import Enum, auto
from functools import partial, wraps
from os import getpid
from typing import Final, Literal, Never, final

from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect, Steps, do, effect, settled
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run

WORK: Final = 200_000
SLOW_WORK: Final = 30 * WORK

type Where = Literal["moved", "in place"]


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
    prompt: bool
    killed: int
    following: FrozenList[str]
    replaced: bool


@final
@record
class Replaced:
    following: str
    later: str
    killed_gone: bool


def worked(size: int) -> int:
    return sum(number * number for number in range(size))


def where(main: int) -> Where:
    _ = worked(WORK)
    return "moved" if getpid() != main else "in place"


def where_slowly(main: int) -> Where:
    _ = worked(SLOW_WORK)
    return "moved" if getpid() != main else "in place"


def where_and_worked(main: int) -> Result[tuple[Where, int], Never]:
    found = worked(WORK)
    return Ok((("moved" if getpid() != main else "in place"), found))


def where_quickly(main: int) -> Where:
    return "moved" if getpid() != main else "in place"


def where_as_result(main: int) -> Result[Where, str]:
    return Ok(where(main))


def reported(main: int) -> Report:
    return Report(
        where=Place.MOVED if where(main) == "moved" else Place.IN_PLACE,
        items=FrozenList((1, 2)),
        table=FrozenOrderedDict((("b", 1), ("a", 2))),
    )


def reported_ok(main: int) -> Result[Report, Report]:
    return Ok(reported(main))


def reported_err(main: int) -> Result[Report, Report]:
    return Err(reported(main))


def raised(main: int) -> Where:
    raise ValueError(where(main))


def nested(main: int) -> Where:
    found = where(main)
    _ = run(settled(Ok(main)))
    return found


def worker_pid(main: int) -> int:
    _ = where(main)
    return getpid()


def made_later(main: int) -> Callable[[], Where]:
    found = where(main)
    return lambda: found


def where_later(main: int) -> Effect[Where, Never]:
    return settled(Ok(where(main)))


def where_maybe_later(main: int) -> Result[Where, str] | Effect[Where, str]:
    return settled(Ok(where(main)))


@effect
async def where_awaited(main: int) -> Result[Where, Never]:
    found: Result[Where, Never] = Ok(where(main))
    return await found


@do
def where_stepped(main: int) -> Steps[Where, Never]:
    found = yield from where_later(main)
    return found


def logged[**P, T](work: Callable[P, T]) -> Callable[P, T]:
    @wraps(work)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        return work(*args, **kwargs)

    return wrapped


@logged
def where_logged(main: int) -> Where:
    return where(main)


@logged
def where_logged_later(main: int) -> Effect[Where, Never]:
    return where_later(main)


def closure(size: int) -> Callable[[int], Where]:
    def inner(main: int) -> Where:
        _ = worked(size)
        return "moved" if getpid() != main else "in place"

    return inner


@final
@record
class Locator:
    size: int

    def where(self, main: int) -> Where:
        _ = worked(self.size)
        return "moved" if getpid() != main else "in place"


def moving() -> FrozenOrderedDict[str, Callable[[int], object]]:
    return FrozenOrderedDict((
        ("returns a result", where_as_result),
        ("returns a literal", where),
        ("partial", partial(where)),
        ("partial of a partial", partial(partial(where_as_result))),
        ("bound method", Locator(size=WORK).where),
        ("wrapper of a plain step", where_logged),
    ))


def staying() -> FrozenOrderedDict[str, Callable[[int], object]]:
    return FrozenOrderedDict((
        ("returns an effect", where_later),
        ("returns a result or an effect", where_maybe_later),
        ("effect decorator", where_awaited),
        ("effect do", where_stepped),
        ("wrapper of an effect step", where_logged_later),
        ("partial of an effect step", partial(where_later)),
        ("lambda", lambda main: where(main) if main else "in place"),
        ("closure", closure(WORK)),
        ("fast step", where_quickly),
    ))
