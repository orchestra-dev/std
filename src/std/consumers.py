from collections import Counter
from collections.abc import (
    AsyncIterator,
    Callable,
    Iterable,
    Iterator,
)
from itertools import islice
from types import NoneType
from typing import Protocol, Self, final, overload

lazy from _typeshed import SupportsRichComparison

from std import _subscription
from std._consume import (
    Collect,
    FindWhere,
    Ordered,
    Sharing,
    Taken,
    Until,
)
from std._steps import require_callable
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


@final
class CollectMapping:
    def __rxor__[K, V, E, R](
        self, source: Stream[tuple[K, V], E, R], /
    ) -> Effect[FrozenOrderedDict[K, V], E, R]:
        return (source ^ Collect()) >> FrozenOrderedDict[K, V].of_pairs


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
            streamed(source).subscribed,
            by=self._reduce,
            sharing=Sharing(every=True),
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
    def __rxor__[K, V](
        self, source: Iterable[tuple[K, V]], /
    ) -> Relation[K, V]:
        return Relation.of(source)

    @staticmethod
    def reduced[K, V](items: Iterable[tuple[K, V]], /) -> Relation[K, V]:
        return Relation.of(items)


def related() -> Related:
    return Related()


def _tally[T](items: Iterable[T], /) -> FrozenOrderedDict[T, int]:
    return FrozenOrderedDict.of(Counter(items))


@final
class Tallied:
    def __rxor__[T](self, source: Iterable[T], /) -> FrozenOrderedDict[T, int]:
        return _tally(source)

    @staticmethod
    def reduced[T](items: Iterable[T], /) -> FrozenOrderedDict[T, int]:
        return _tally(items)


def tallied() -> Tallied:
    return Tallied()


@final
@stateful
class Grouped[T, K]:
    by: Callable[[T], K]

    def __rxor__[S](
        self: Grouped[S, K], source: Iterable[S], /
    ) -> FrozenOrderedDict[K, FrozenList[S]]:
        return self.reduced(source)

    def reduced[S](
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

    def __rxor__[S](
        self: Totalled[S, K, N], source: Iterable[S], /
    ) -> FrozenOrderedDict[K, N]:
        return self.reduced(source)

    def reduced[S](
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

    def __rxor__[T](self, source: Iterable[T], /) -> FrozenList[T]:
        return self.reduced(source)

    def reduced[T](self, items: Iterable[T], /) -> FrozenList[T]:
        return FrozenList.of(islice(_repeats(items), self.at_most))


def duplicated(*, at_most: int | None = None) -> Duplicated:
    return Duplicated(at_most=at_most)


def ordered[T](*, by: Callable[[T], SupportsRichComparison]) -> Ordered[T]:
    require_callable(by)
    return Ordered(by=by)


def taken(count: int, /) -> Taken:
    return Taken(count=max(count, 0))


def until[T](stops: Callable[[T], bool], /) -> Until[T]:
    require_callable(stops)
    return Until(stops=stops)
