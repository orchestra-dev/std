from contextlib import AbstractAsyncContextManager
from contextvars import ContextVar
from itertools import islice
from typing import Final, Never, Protocol, final, runtime_checkable
lazy from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Sequence,
)

lazy from _typeshed import SupportsRichComparison

from std.collections import FrozenList
from std.record import stateful
from std.result import Err, Ok, Result

type Subscription[T, E] = Callable[
    [], AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]
]


@final
@stateful
class Sharing:
    every: bool


shared: Final[ContextVar[Sharing | None]] = ContextVar(
    "std_shared_trips", default=None
)


class Reflected[Source = Never, Output = object](Protocol):
    def __rxor__(self, source: Source, /) -> Output: ...


@runtime_checkable
class Reduction[T, Out](Protocol):
    def reduced(self, items: Iterable[T], /) -> Out: ...


async def materialized[T, E](
    items: AsyncIterator[Result[T, E]],
) -> Result[FrozenList[T], E]:
    values = list[T]()
    async for item in items:
        match item:
            case Err(error):
                return Err(error)
            case _:
                values.append(item.value)
    return Ok(FrozenList.of(values))


@final
class FindWhere[T, F]:
    __slots__: Sequence[str] = ("_accepts", "_missing")

    def __init__(
        self,
        accepts: Callable[[T], bool],
        *,
        missing: Callable[[], F],
    ) -> None:
        self._accepts: Final = accepts
        self._missing: Final = missing

    async def chosen[U, E](
        self: FindWhere[U, F],
        source: Awaitable[Result[U, E]],
        /,
    ) -> Result[U, E | F]:
        match await source:
            case Ok(value) if not self._accepts(value):
                return Err(self._missing())
            case found:
                return found

    async def matching[U, E](
        self: FindWhere[U, F],
        items: AsyncIterator[Result[U, E]],
        /,
    ) -> Result[U, E | F]:
        async for item in items:
            match item:
                case Err(error):
                    return Err(error)
                case _:
                    if self._accepts(item.value):
                        return Ok(item.value)
        return Err(self._missing())


@final
@stateful
class Ordered[T]:
    by: Callable[[T], SupportsRichComparison]

    def arranged(self, items: Iterable[T], /) -> Iterable[object]:
        return FrozenList.of(sorted(items, key=self.by))


@final
@stateful
class Taken:
    count: int

    def arranged[T](self, items: Iterable[T], /) -> Iterable[T]:
        return islice(items, self.count)


@final
@stateful
class Until[T]:
    stops: Callable[[T], bool]

    def arranged(self, items: Iterable[T], /) -> Iterator[object]:
        for item in items:
            yield item
            if self.stops(item):
                return
