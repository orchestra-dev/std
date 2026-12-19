from functools import partial
from itertools import accumulate, chain, count, repeat, zip_longest
from math import inf
from operator import mul
from typing import Final, Protocol, final, override
lazy from collections.abc import Callable, Iterator

from std.record import record

_least_jitter: Final = 0.8
_jitter_span: Final = 0.4


class RandomPort(Protocol):
    def random(self) -> float: ...


class Combinable(Protocol):
    def delays(self, random: RandomPort, /) -> Iterator[float]: ...

    def __and__(self: Schedule, other: Schedule) -> Both:
        return Both(left=self, right=other)

    def __or__(self: Schedule, other: Schedule) -> Either:
        return Either(left=self, right=other)

    def __rshift__[S: Schedule](
        self: Schedule, transform: Callable[[Schedule], S], /
    ) -> S:
        return transform(self)


@final
@record
class Spaced(Combinable):
    seconds: float

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return repeat(self.seconds)


@final
@record
class Linear(Combinable):
    seconds: float

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return map(partial(mul, self.seconds), count(1))


@final
@record
class Exponential(Combinable):
    seconds: float
    factor: float = 2.0

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return accumulate(repeat(self.factor), mul, initial=self.seconds)


@final
@record
class Times(Combinable):
    count: int

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return repeat(0.0, self.count)


@final
@record
class Both(Combinable):
    left: Schedule
    right: Schedule

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return map(
            max,
            self.left.delays(random),
            self.right.delays(random),
            strict=False,
        )


@final
@record
class Either(Combinable):
    left: Schedule
    right: Schedule

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return map(
            min,
            zip_longest(
                self.left.delays(random),
                self.right.delays(random),
                fillvalue=inf,
            ),
        )


@final
@record
class Then(Combinable):
    first: Schedule
    then: Schedule

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return chain(self.first.delays(random), self.then.delays(random))


@final
@record
class Capped(Combinable):
    schedule: Schedule
    seconds: float

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return map(min, self.schedule.delays(random), repeat(self.seconds))


def _jittered(delay: float, *, random: RandomPort) -> float:
    return delay * (_least_jitter + _jitter_span * random.random())


@final
@record
class Jittered(Combinable):
    schedule: Schedule

    @override
    def delays(self, random: RandomPort, /) -> Iterator[float]:
        return (
            _jittered(delay, random=random)
            for delay in self.schedule.delays(random)
        )


type Schedule = (
    Spaced
    | Linear
    | Exponential
    | Times
    | Both
    | Either
    | Then
    | Capped
    | Jittered
)


def take(count: int, /) -> Callable[[Schedule], Both]:
    def bounded(schedule: Schedule) -> Both:
        return Times(count=count) & schedule

    return bounded


def cap(*, seconds: float) -> Callable[[Schedule], Capped]:
    def capped(schedule: Schedule) -> Capped:
        return Capped(schedule=schedule, seconds=seconds)

    return capped


def jitter(schedule: Schedule, /) -> Jittered:
    return Jittered(schedule=schedule)


def then(following: Schedule, /) -> Callable[[Schedule], Then]:
    def combined(schedule: Schedule) -> Then:
        return Then(first=schedule, then=following)

    return combined
