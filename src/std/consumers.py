from collections import Counter
from collections.abc import (
    AsyncIterator,
    Callable,
    Collection,
    Iterable,
    Iterator,
)
from itertools import islice
from types import NoneType
from typing import Protocol, Self, final, overload

from std import _subscription
from std._consume import Collect, FindWhere
from std.collections import FrozenList, FrozenOrderedDict, Relation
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
            return (streamed(source) ^ collect()) >> Relation[K, V].of
        return Relation.of(source)


def related() -> Related:
    return Related()


type _Items[T] = Collection[T] | Iterator[T]


def _tally[T](items: Iterable[T], /) -> FrozenOrderedDict[T, int]:
    return FrozenOrderedDict.of(Counter(items))


@final
class Tallied:
    @overload
    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[FrozenOrderedDict[T, int], E, R]: ...

    @overload
    def __rxor__[T](
        self, source: _Items[T], /
    ) -> FrozenOrderedDict[T, int]: ...

    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R] | _Items[T], /
    ) -> Effect[FrozenOrderedDict[T, int], E, R] | FrozenOrderedDict[T, int]:
        if isinstance(source, Collection | Iterator):
            return _tally(source)
        return (streamed(source) ^ collect()) >> _tally


def tallied() -> Tallied:
    return Tallied()


@final
@stateful
class Grouped[T, K]:
    by: Callable[[T], K]

    @overload
    def __rxor__[S, E, R](
        self: Grouped[S, K], source: Stream[S, E, R] | Effect[S, E, R], /
    ) -> Effect[FrozenOrderedDict[K, FrozenList[S]], E, R]: ...

    @overload
    def __rxor__[S](
        self: Grouped[S, K], source: _Items[S], /
    ) -> FrozenOrderedDict[K, FrozenList[S]]: ...

    def __rxor__[S, E, R](
        self: Grouped[S, K],
        source: Stream[S, E, R] | Effect[S, E, R] | _Items[S],
        /,
    ) -> (
        Effect[FrozenOrderedDict[K, FrozenList[S]], E, R]
        | FrozenOrderedDict[K, FrozenList[S]]
    ):
        if isinstance(source, Collection | Iterator):
            return self._of(source)
        return (streamed(source) ^ collect()) >> self._of

    def _of[S](
        self: Grouped[S, K], items: Iterable[S], /
    ) -> FrozenOrderedDict[K, FrozenList[S]]:
        groups = dict[K, list[S]]()
        for item in items:
            groups.setdefault(self.by(item), []).append(item)
        return FrozenOrderedDict.of_pairs(
            (key, FrozenList.of(members)) for key, members in groups.items()
        )


def grouped[T, K](*, by: Callable[[T], K]) -> Grouped[T, K]:
    return Grouped(by=by)


@final
@stateful
class Totalled[T, K, N: (int, float)]:
    by: Callable[[T], K]
    of: Callable[[T], N]

    @overload
    def __rxor__[S, E, R](
        self: Totalled[S, K, N], source: Stream[S, E, R] | Effect[S, E, R], /
    ) -> Effect[FrozenOrderedDict[K, N], E, R]: ...

    @overload
    def __rxor__[S](
        self: Totalled[S, K, N], source: _Items[S], /
    ) -> FrozenOrderedDict[K, N]: ...

    def __rxor__[S, E, R](
        self: Totalled[S, K, N],
        source: Stream[S, E, R] | Effect[S, E, R] | _Items[S],
        /,
    ) -> Effect[FrozenOrderedDict[K, N], E, R] | FrozenOrderedDict[K, N]:
        if isinstance(source, Collection | Iterator):
            return self._of(source)
        return (streamed(source) ^ collect()) >> self._of

    def _of[S](
        self: Totalled[S, K, N], items: Iterable[S], /
    ) -> FrozenOrderedDict[K, N]:
        sums = dict[K, N]()
        for item in items:
            key = self.by(item)
            sums.update(((key, sums.get(key, 0) + self.of(item)),))
        return FrozenOrderedDict.of(sums)


def totalled[T, K, N: (int, float)](
    *, by: Callable[[T], K], of: Callable[[T], N]
) -> Totalled[T, K, N]:
    return Totalled(by=by, of=of)


def _repeats[T](items: Iterable[T], /) -> Iterator[T]:
    seen = set[T]()
    reported = set[T]()
    for item in items:
        if item not in seen:
            seen.add(item)
        elif item not in reported:
            reported.add(item)
            yield item


@final
@stateful
class Duplicated:
    at_most: int | None

    @overload
    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R], /
    ) -> Effect[FrozenList[T], E, R]: ...

    @overload
    def __rxor__[T](self, source: _Items[T], /) -> FrozenList[T]: ...

    def __rxor__[T, E, R](
        self, source: Stream[T, E, R] | Effect[T, E, R] | _Items[T], /
    ) -> Effect[FrozenList[T], E, R] | FrozenList[T]:
        if isinstance(source, Collection | Iterator):
            return self._of(source)
        return (streamed(source) ^ collect()) >> self._of

    def _of[T](self, items: Iterable[T], /) -> FrozenList[T]:
        return FrozenList.of(islice(_repeats(items), self.at_most))


def duplicated(*, at_most: int | None = None) -> Duplicated:
    return Duplicated(at_most=at_most)
