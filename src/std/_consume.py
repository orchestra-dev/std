from contextlib import aclosing
from typing import Final, Never, Protocol, final
lazy from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

from std.collections import FrozenList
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
class FindWhere[T, F]:
    __slots__: Sequence[str] = ("_accepts", "_missing")

    def __init__(
        self, accepts: Callable[[T], bool], /, *, missing: Callable[[], F]
    ) -> None:
        self._accepts: Final = accepts
        self._missing: Final = missing

    async def chosen[U, E](
        self: FindWhere[U, F], source: Awaitable[Result[U, E]], /
    ) -> Result[U, E | F]:
        found = await source
        if isinstance(found, Err) or self._accepts(found.value):
            return found
        return Err(self._missing())

    async def matching[U, E](
        self: FindWhere[U, F],
        pull: Callable[[], AsyncGenerator[Result[U, E]]],
        /,
    ) -> Result[U, E | F]:
        async with aclosing(pull()) as pulled:
            async for item in pulled:
                if isinstance(item, Err):
                    return Err(item.error)
                if self._accepts(item.value):
                    return Ok(item.value)
        return Err(self._missing())
