from itertools import accumulate, chain, repeat, zip_longest
from math import inf
from operator import mul
from typing import Final, Protocol, final, override
lazy from collections.abc import Iterator

from std.record import record

_least_jitter: Final = 0.8
_jitter_span: Final = 0.4


class RandomPort(Protocol):
    def random(self) -> float: ...


class _Combinable(Protocol):
    def delays(self, *, random: RandomPort) -> Iterator[float]: ...

    def __and__(self: Schedule, other: Schedule) -> Both:
        return Both(left=self, right=other)

    def __or__(self: Schedule, other: Schedule) -> Either:
        return Either(left=self, right=other)

    def __rshift__(self: Schedule, other: Schedule) -> Then:
        return Then(first=self, then=other)

    def capped(self: Schedule, *, seconds: float) -> Capped:
        return Capped(schedule=self, seconds=seconds)

    def jittered(self: Schedule) -> Jittered:
        return Jittered(schedule=self)


@final
@record
class Spaced(_Combinable):
    seconds: float

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return repeat(self.seconds)


@final
@record
class Exponential(_Combinable):
    seconds: float
    factor: float = 2.0

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return accumulate(repeat(self.factor), mul, initial=self.seconds)


@final
@record
class Times(_Combinable):
    count: int

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return repeat(0.0, self.count)


@final
@record
class Both(_Combinable):
    left: Schedule
    right: Schedule

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return map(
            max,
            self.left.delays(random=random),
            self.right.delays(random=random),
            strict=False,
        )


@final
@record
class Either(_Combinable):
    left: Schedule
    right: Schedule

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return map(
            min,
            zip_longest(
                self.left.delays(random=random),
                self.right.delays(random=random),
                fillvalue=inf,
            ),
        )


@final
@record
class Then(_Combinable):
    first: Schedule
    then: Schedule

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return chain(
            self.first.delays(random=random), self.then.delays(random=random)
        )


@final
@record
class Capped(_Combinable):
    schedule: Schedule
    seconds: float

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return map(
            min, self.schedule.delays(random=random), repeat(self.seconds)
        )


def _jittered(delay: float, *, random: RandomPort) -> float:
    return delay * (_least_jitter + _jitter_span * random.random())


@final
@record
class Jittered(_Combinable):
    schedule: Schedule

    @override
    def delays(self, *, random: RandomPort) -> Iterator[float]:
        return (
            _jittered(delay, random=random)
            for delay in self.schedule.delays(random=random)
        )


type Schedule = (
    Spaced | Exponential | Times | Both | Either | Then | Capped | Jittered
)
