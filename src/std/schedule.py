from functools import partial, reduce
from itertools import accumulate, chain, count, repeat, starmap, zip_longest
from math import inf
from operator import mul
from typing import Final, Never, Protocol, final, overload, override
lazy from collections.abc import AsyncGenerator, Callable, Iterator

from std._consume import FindWhere, Reflected
from std.collections import FrozenList
from std.effect import Effect, Random
from std.record import record, stateful
from std.result import Ok, Result, value
lazy from std.stream import Stream, stream

_least_jitter: Final = 0.8
_jitter_span: Final = 0.4


type _Delay[R] = Ok[float] | Effect[float, Never, R]


def _combined[R](
    left: _Delay[R],
    right: _Delay[R],
    *,
    choose: Callable[[float, float], float],
) -> _Delay[R]:
    match left, right:
        case Ok(one), Ok(other):
            return Ok(choose(one, other))
        case _:
            pass

    async def selected() -> Ok[float]:
        first = value(await left)
        second = value(await right)
        return Ok(choose(first, second))

    return Effect(selected)


class Schedule[R = Never](Protocol):
    def steps(self) -> Iterator[_Delay[R]]: ...

    @overload
    def __xor__(
        self,
        finish: type[FrozenList[object]],
        /,
    ) -> Effect[FrozenList[float], Never, R]: ...

    @overload
    def __xor__[F](
        self,
        finish: FindWhere[float, F],
        /,
    ) -> Effect[float, F, R]: ...

    @overload
    def __xor__[T](
        self,
        finish: Reflected[Stream[float, Never, R], T],
        /,
    ) -> T: ...

    def __xor__[F, T](
        self,
        finish: type[FrozenList[object]]
        | FindWhere[float, F]
        | Reflected[Stream[float, Never, R], T],
        /,
    ) -> Effect[FrozenList[float] | float, F, R] | T:
        @stream
        async def sampled() -> AsyncGenerator[Result[float, Never]]:
            for step in self.steps():
                yield await step

        delays: Stream[float, Never, R] = sampled()
        return delays ^ finish

    def __rshift__[S](self, following: _Transform[S], /) -> Schedule[R | S]:
        _require_transform(following)

        def apply(
            schedule: Schedule[R | S],
            step: _Change[S],
        ) -> Schedule[R | S]:
            return step(schedule)

        return reduce(apply, following.changes, self)

    def __and__[S](self, other: Schedule[S], /) -> Schedule[R | S]:
        return Both[R | S](left=self, right=other)

    def __or__[S](self, other: Schedule[S], /) -> Schedule[R | S]:
        return Either[R | S](left=self, right=other)


@final
@record
class Spaced(Schedule[Never]):
    seconds: float

    @override
    def steps(self) -> Iterator[Ok[float]]:
        return repeat(Ok(self.seconds))


@final
@record
class Linear(Schedule[Never]):
    seconds: float

    @override
    def steps(self) -> Iterator[Ok[float]]:
        delays = map(partial(mul, self.seconds), count(1))
        return map(Ok, delays)


@final
@record
class Exponential(Schedule[Never]):
    seconds: float
    factor: float = 2.0

    @override
    def steps(self) -> Iterator[Ok[float]]:
        delays = accumulate(repeat(self.factor), mul, initial=self.seconds)
        return map(Ok, delays)


@final
@record
class Times(Schedule[Never]):
    count: int

    @override
    def steps(self) -> Iterator[Ok[float]]:
        return repeat(Ok(0.0), self.count)


@final
@record
class Both[R = Never](Schedule[R]):
    left: Schedule[R]
    right: Schedule[R]

    @override
    def steps(self) -> Iterator[_Delay[R]]:
        return map(
            partial(_combined, choose=max),
            self.left.steps(),
            self.right.steps(),
            strict=False,
        )


@final
@record
class Either[R = Never](Schedule[R]):
    left: Schedule[R]
    right: Schedule[R]

    @override
    def steps(self) -> Iterator[_Delay[R]]:
        pairs = zip_longest(
            self.left.steps(), self.right.steps(), fillvalue=Ok(inf)
        )
        return starmap(partial(_combined, choose=min), pairs)


@final
@record
class Then[R = Never](Schedule[R]):
    first: Schedule[R]
    then: Schedule[R]

    @override
    def steps(self) -> Iterator[_Delay[R]]:
        return chain(self.first.steps(), self.then.steps())


@final
@record
class Capped[R = Never](Schedule[R]):
    schedule: Schedule[R]
    seconds: float

    @override
    def steps(self) -> Iterator[_Delay[R]]:
        limit = Ok(self.seconds)
        return (
            _combined(step, limit, choose=min) for step in self.schedule.steps()
        )


def _jittered[R](delay: _Delay[R]) -> Effect[float, Never, R | Random]:
    async def varied() -> Ok[float]:
        seconds = value(await delay)
        random = value(await Random.need())
        return Ok(seconds * (_least_jitter + _jitter_span * random.random()))

    return Effect(varied)


@final
@record
class Jittered[R = Never](Schedule[R | Random]):
    schedule: Schedule[R]

    @override
    def steps(self) -> Iterator[Effect[float, Never, R | Random]]:
        return map(_jittered, self.schedule.steps())


@final
class _ScheduleOperandError(TypeError):
    @override
    def __str__(self) -> str:
        return "Pipe a schedule through a schedule step with >>."


def _require_transform(operand: object, /) -> None:
    match operand:
        case _Transform():
            return
        case _:
            raise _ScheduleOperandError


class _Change[S](Protocol):
    def __call__[R = Never](
        self,
        schedule: Schedule[R],
        /,
    ) -> Schedule[R | S]: ...


@final
@stateful
class _Transform[S]:
    changes: FrozenList[_Change[S]]

    def __rshift__[R](self, following: _Transform[R], /) -> _Transform[S | R]:
        _require_transform(following)
        return _Transform[S | R](changes=self.changes + following.changes)


def take(count: int, /) -> _Transform[Never]:
    def bounded[R = Never](schedule: Schedule[R], /) -> Both[R]:
        return Both[R](left=Times(count=count), right=schedule)

    return _Transform[Never](changes=FrozenList[_Change[Never]](bounded))


def cap(*, seconds: float) -> _Transform[Never]:
    def capped[R = Never](schedule: Schedule[R], /) -> Capped[R]:
        return Capped(schedule=schedule, seconds=seconds)

    return _Transform[Never](changes=FrozenList[_Change[Never]](capped))


def _varied[R](schedule: Schedule[R], /) -> Jittered[R]:
    return Jittered(schedule=schedule)


jitter: Final = _Transform[Random](changes=FrozenList[_Change[Random]](_varied))


def then[R = Never](following: Schedule[R], /) -> _Transform[R]:
    def combined[S = Never](schedule: Schedule[S], /) -> Then[S | R]:
        return Then[S | R](first=schedule, then=following)

    return _Transform[R](changes=FrozenList[_Change[R]](combined))
