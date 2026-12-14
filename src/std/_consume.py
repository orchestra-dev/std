from contextlib import aclosing
from typing import Final, Never, Protocol, final
lazy from collections.abc import AsyncGenerator, Callable, Sequence

from std.collections import FrozenList
from std.record import record
from std.result import Err, Ok, Result


class Reflected(Protocol):
    def __rxor__(self, source: Never, /) -> object: ...


async def materialized[T, E](
    pull: Callable[[], AsyncGenerator[Result[T, E]]],
) -> Result[FrozenList[T], E]:
    async with aclosing(pull()) as pulled:
        values = list[T]()
        async for item in pulled:
            if isinstance(item, Err):
                return Err(item.error)
            values.append(item.value)
        return Ok(FrozenList(values))


@final
@record
class NoMatch: ...


@final
class FindWhere[T]:
    __slots__: Sequence[str] = ("_accepts",)

    def __init__(self, accepts: Callable[[T], bool], /) -> None:
        self._accepts: Final = accepts

    def accepts(self, value: T, /) -> bool:
        return self._accepts(value)


def chosen[T](value: T, *, accepts: Callable[[T], bool]) -> Result[T, NoMatch]:
    return Ok(value) if accepts(value) else Err(NoMatch())


async def matching[T, E](
    pull: Callable[[], AsyncGenerator[Result[T, E]]],
    *,
    accepts: Callable[[T], bool],
) -> Result[T, E | NoMatch]:
    async with aclosing(pull()) as pulled:
        async for item in pulled:
            if isinstance(item, Err):
                return Err(item.error)
            if accepts(item.value):
                return Ok(item.value)
    return Err(NoMatch())
