from collections import deque
from functools import partial
from time import perf_counter
from typing import Final, Never, TypeGuard, TypeIs, final
lazy from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Collection,
    Iterator,
)

from anyio.to_thread import run_sync

from std import result
from std._scope import real_work
from std._steps import Fuses
from std.collections import FrozenList
from std.effect import Catch, Effect
from std.record import stateful
from std.result import Err, Ok, Result, outcome

_TRIP_SECONDS: Final = 0.0005


async def run[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X]
) -> Result[T, E | X]:
    with real_work():
        try:
            value = await run_sync(work)
        except catching as error:
            return Err(error)
        return outcome(value)


def guarded[X: Exception](caught: Catch[X], /) -> result.Catching[X]:
    if isinstance(caught, tuple):
        return result.catching(*caught)
    return result.catching(caught)


@final
@stateful
class Both[A, M, T, F, G]:
    first: Callable[[A], Result[M, F]]
    second: Callable[[M], Result[T, G]]

    def __call__(self, value: A, /) -> Result[T, F | G]:
        match self.first(value):
            case Ok(found):
                return self.second(found)
            case failure:
                return Err(failure.error)


@final
@stateful
class Trip[A, E, T, F]:
    source: Callable[[], Awaitable[Result[A, E]]]
    run: Callable[[A], Result[T, F]]

    async def __call__(self) -> Result[T, E | F]:
        match await self.source():
            case Ok(value):
                return await run(partial(self.run, value), catching=())
            case failure:
                return Err(failure.error)


def _tripped[A, F](
    work: Callable[[], Awaitable[Result[A, F]]], /
) -> TypeGuard[Trip[object, F, A, F]]:
    return isinstance(work, Trip)


def following[A, F, T, G](
    work: Callable[[], Awaitable[Result[A, F]]],
    ran: Callable[[A], Result[T, G]],
    /,
) -> Callable[[], Awaitable[Result[T, F | G]]]:
    if _tripped(work):
        return Trip(source=work.source, run=Both(first=work.run, second=ran))
    return Trip(source=work, run=ran)


@final
@stateful
class _Recovered[A, T, E, X, U, F]:
    ran: Callable[[A], Result[T, E | X]]
    kind: type[X]
    handle: Result[U, F]

    def __call__(self, value: A, /) -> Result[T | U, E | F]:
        match self.ran(value):
            case Err(error) if isinstance(error, self.kind):
                return self.handle
            case Err(error):
                return Err(error)
            case found:
                return found


@final
@stateful
class _Carried[T, E]:
    results: FrozenList[Result[T, E]]
    raised: Exception | None


def _carried[A, T, E](
    ran: Callable[[A], Result[T, E]], waiting: deque[A], *, most: int
) -> _Carried[T, E]:
    results = list[Result[T, E]]()
    until = perf_counter() + _TRIP_SECONDS
    while waiting and len(results) < most:
        try:
            found = ran(waiting.popleft())
        except Exception as raised:
            return _Carried(results=FrozenList(results), raised=raised)
        results.append(found)
        if isinstance(found, Err) or perf_counter() >= until:
            break
    return _Carried(results=FrozenList(results), raised=None)


def _most[A](waiting: deque[A], *, total: int, whole: bool) -> int:
    return total if whole else total - len(waiting) + 1


@Fuses.register
@final
@stateful
class Observing[A, T, E]:
    ran: Callable[[A], Result[T, E]]

    def __call__(self, value: A, /) -> Effect[T, E]:
        return Effect(partial(run, partial(self.ran, value), catching=()))

    def after[F](
        self, work: Callable[[], Awaitable[Result[A, F]]], /
    ) -> Callable[[], Awaitable[Result[T, E | F]]]:
        return following(work, self.ran)

    def then[U, F](
        self, later: Observing[T, U, F], /
    ) -> Observing[A, U, E | F]:
        return Observing(ran=Both(first=self.ran, second=later.ran))

    def recovered[X, Rest, U, F](
        self: Observing[A, T, X | Rest],
        kind: type[X],
        handle: Result[U, F],
        /,
    ) -> Observing[A, T | U, Rest | F]:
        return Observing(
            ran=_Recovered[A, T, Rest, X, U, F](
                ran=self.ran, kind=kind, handle=handle
            )
        )

    async def over(
        self, values: Collection[A], /, *, whole: bool
    ) -> AsyncGenerator[Result[T, E]]:
        waiting = deque(values)
        most = partial(_most, waiting, total=len(waiting), whole=whole)
        while waiting:
            carried = result.value(
                await run(
                    partial(_carried, self.ran, waiting, most=most()),
                    catching=(),
                )
            )
            for found in carried.results:
                yield found
            if carried.raised is not None:
                raise carried.raised


def observing[A, T, X: Exception, E = Never](
    work: Callable[[A], Result[T, E] | T], /, *, catching: Catch[X]
) -> Observing[A, T, E | X]:
    return Observing(ran=guarded(catching)(work))


def observes[A, U, F](
    step: Callable[[A], object], /
) -> TypeIs[Observing[A, U, F]]:
    return isinstance(step, Observing)
