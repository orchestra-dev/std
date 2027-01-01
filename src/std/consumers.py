from collections.abc import AsyncIterator, Callable, Iterable
from types import NoneType
from typing import Protocol, Self, final, overload

from std import _subscription
from std._consume import Collect, FindWhere
from std.collections import FrozenOrderedDict, Relation
from std.effect import Effect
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


@final
class CollectMapping:
    def __rxor__[K, V, E, R](
        self, source: Stream[tuple[K, V], E, R], /
    ) -> Effect[FrozenOrderedDict[K, V], E, R]:
        return (source ^ Collect()) >> FrozenOrderedDict[K, V]


@overload
def collect() -> Collect: ...


@overload
def collect(
    into: type[FrozenOrderedDict[object, object]], /
) -> CollectMapping: ...


def collect(
    into: type[FrozenOrderedDict[object, object]] | None = None, /
) -> Collect | CollectMapping:
    return CollectMapping() if into is not None else Collect()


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
            return _subscription.effect_scope(source)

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
        return _subscription.consumed(
            streamed(source).subscribed, by=self._reduce
        )

    async def _reduce[E](
        self, items: AsyncIterator[Result[T, E]], /
    ) -> Result[A, E]:
        held = self.initial()
        async for item in items:
            if isinstance(item, Err):
                return Err(item.error)
            held = self.step(held, item.value)
        return Ok(held)


def fold[A, T](
    initial: Callable[[], A], *, step: Callable[[A, T], A]
) -> Fold[A, T]:
    return Fold(initial=initial, step=step)


@final
class Drain:
    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[None, E, R]:
        def discarded(_held: None, _item: T) -> None:
            return None

        return source ^ fold(NoneType, step=discarded)


def drain() -> Drain:
    return Drain()


@final
class Related:
    @overload
    def __rxor__[K, V, E, R](
        self,
        source: Stream[tuple[K, V], E, R] | Effect[tuple[K, V], E, R],
        /,
    ) -> Effect[Relation[K, V], E, R]: ...

    @overload
    def __rxor__[K, V](
        self, source: Iterable[tuple[K, V]], /
    ) -> Relation[K, V]: ...

    def __rxor__[K, V, E, R](
        self,
        source: Stream[tuple[K, V], E, R]
        | Effect[tuple[K, V], E, R]
        | Iterable[tuple[K, V]],
        /,
    ) -> Effect[Relation[K, V], E, R] | Relation[K, V]:
        if isinstance(source, Stream | Effect):
            return (streamed(source) ^ collect()) >> Relation[K, V]
        return Relation(source)


def related() -> Related:
    return Related()
