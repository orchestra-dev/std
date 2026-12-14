from collections.abc import Callable
from typing import Protocol, Self, final, overload

from std.collections import FrozenList
from std.effect import Effect, Steps, do
from std.record import record, stateful
from std.result import Err, Ok, Result, outcome
from std.stream import Stream, streamed


class Comparable(Protocol):
    def __lt__(self, other: Self, /) -> bool: ...


@final
@record
class Empty: ...


@final
@record
class NoMatch: ...


@final
class Collect:
    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[FrozenList[T], E, R]:
        return streamed(source).collected()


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

        start: Result[T, Empty] = Err(Empty())
        return source.folded(start, step=larger) >> outcome


def maximum() -> Maximum:
    return Maximum()


@final
@stateful
class FirstWhere[T]:
    accepts: Callable[[T], bool]

    @overload
    def __rxor__[U, E, R](
        self: FirstWhere[object], source: Stream[U, E, R] | Effect[U, E, R], /
    ) -> Effect[U, E | NoMatch, R]: ...

    @overload
    def __rxor__[E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[T, E | NoMatch, R]: ...

    def __rxor__[U, E, R](
        self: FirstWhere[U], source: Stream[U, E, R] | Effect[U, E, R], /
    ) -> Effect[U, E | NoMatch, R]:
        def matched(_: Result[U, NoMatch], value: U) -> Result[U, NoMatch]:
            return Ok(value)

        start: Result[U, NoMatch] = Err(NoMatch())
        matches = streamed(source).kept(self.accepts).taken(1)
        return matches.folded(start, step=matched) >> outcome


def first_where[T](accepts: Callable[[T], bool], /) -> FirstWhere[T]:
    return FirstWhere(accepts=accepts)


@final
@stateful
class Fold[A, T]:
    initial: Callable[[], A]
    step: Callable[[A, T], A]

    def __rxor__[E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[A, E, R]:
        @do
        def reduced() -> Steps[A, E, R]:
            return (
                yield from streamed(source).folded(
                    self.initial(), step=self.step
                )
            )

        return reduced()


def fold[A, T](
    initial: Callable[[], A], *, step: Callable[[A, T], A]
) -> Fold[A, T]:
    return Fold(initial=initial, step=step)
