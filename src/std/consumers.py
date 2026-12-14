from collections.abc import AsyncIterator, Callable
from functools import partial
from typing import Protocol, Self, final, overload

from std._consume import Collect, FindWhere
from std.effect import Effect, scoped
from std.record import record, stateful
from std.result import Err, Ok, Result, outcome
from std.stream import Stream, streamed


@final
@record
class NoMatch: ...


class Comparable(Protocol):
    def __lt__(self, other: Self, /) -> bool: ...


@final
@record
class Empty: ...


def collect() -> Collect:
    return Collect()


@final
class Maximum:
    @overload
    def __rxor__[T: Comparable, E, R](
        self, source: Effect[T, E, R], /
    ) -> Effect[T, E, R]: ...

    @overload
    def __rxor__[T: Comparable, E, R](
        self, source: Stream[T, E, R], /
    ) -> Effect[T, E | Empty, R]: ...

    def __rxor__[T: Comparable, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[T, E | Empty, R]:
        if isinstance(source, Effect):
            return source

        def larger(best: Result[T, Empty], value: T) -> Result[T, Empty]:
            if isinstance(best, Err) or best.value < value:
                return Ok(value)
            return best

        def initial() -> Result[T, Empty]:
            return Err(Empty())

        return (source ^ fold(initial, step=larger)) >> outcome


def maximum() -> Maximum:
    return Maximum()


def find_where[T](accepts: Callable[[T], bool], /) -> FindWhere[T, NoMatch]:
    return FindWhere(accepts, missing=NoMatch)


@final
@stateful
class Fold[A, T]:
    initial: Callable[[], A]
    step: Callable[[A, T], A]

    def __rxor__[E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[A, E, R]:
        async def reduced() -> Result[A, E]:
            async with streamed(source).subscribed() as items:
                return await _folded(
                    items, start=self.initial(), step=self.step
                )

        return scoped(Effect(reduced))


def fold[A, T](
    initial: Callable[[], A], *, step: Callable[[A, T], A]
) -> Fold[A, T]:
    return Fold(initial=initial, step=step)


async def _folded[A, T, E](
    items: AsyncIterator[Result[T, E]], *, start: A, step: Callable[[A, T], A]
) -> Result[A, E]:
    held = start
    async for item in items:
        if isinstance(item, Err):
            return Err(item.error)
        held = step(held, item.value)
    return Ok(held)


@final
class Drain:
    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[None, E, R]:
        return scoped(Effect(partial(_drained, streamed(source))))


async def _drained[T, E](source: Stream[T, E, object]) -> Result[None, E]:
    async with source.subscribed() as items:
        async for item in items:
            if isinstance(item, Err):
                return Err(item.error)
    return Ok(None)


def drain() -> Drain:
    return Drain()
