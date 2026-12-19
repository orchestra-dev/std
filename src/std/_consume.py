from contextlib import AbstractAsyncContextManager
from typing import Final, Never, Protocol, final, override
lazy from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

from std.collections import FrozenList
from std.result import Err, Ok, Result

type Subscription[T, E] = Callable[
    [], AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]
]


@final
class _ExpectedWorkError(TypeError):
    @override
    def __str__(self) -> str:
        return "Expected an Effect or a step."


def require_step(body: object) -> None:
    if not callable(body):
        raise _ExpectedWorkError


class Reflected(Protocol):
    def __rxor__(self, source: Never, /) -> object: ...


@final
class Collect: ...


async def materialized[T, E](
    items: AsyncIterator[Result[T, E]],
) -> Result[FrozenList[T], E]:
    values = list[T]()
    async for item in items:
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
        self: FindWhere[U, F], items: AsyncIterator[Result[U, E]], /
    ) -> Result[U, E | F]:
        async for item in items:
            if isinstance(item, Err):
                return Err(item.error)
            if self._accepts(item.value):
                return Ok(item.value)
        return Err(self._missing())
