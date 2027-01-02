from functools import partial
from itertools import islice
from operator import length_hint
from time import perf_counter
from typing import Final, Never, TypeGuard, cast, final
lazy from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
)

from anyio.to_thread import run_sync

from std import result
from std._consume import Sharing
from std._scope import real_work
from std._steps import Extends, Fuses
from std.collections import FrozenList
from std.effect import Catch, Effect
from std.record import stateful
from std.result import Err, Ok, Result, outcome
from std.schema import Malformed

_TRIP_SECONDS: Final = 0.0005


async def run[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T],
    *,
    catching: Catch[X],
) -> Result[T, E | X]:
    with real_work():
        try:
            value = await run_sync(work)
        except catching as error:
            return Err(error)
        return outcome(value)


def guarded[X: Exception](caught: Catch[X], /) -> result.Catching[X]:
    match caught:
        case tuple():
            return result.catching(*caught)
        case _:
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
class Settling[A, B, E]:
    work: Callable[[A], Result[B, E] | B]

    def __call__(self, value: A, /) -> Result[B, E]:
        return outcome(self.work(value))


def _placed[F](error: F, /, *, origin: str) -> F:
    match error:
        case Malformed():
            return cast("F", error.at(origin))
        case _:
            return error


@final
@stateful
class _Sourced[A, M, T, F, G]:
    first: Callable[[A], Result[M, F]]
    second: Callable[[M], Result[T, G]]
    origin: Callable[[A], str]

    def __call__(self, value: A, /) -> Result[T, F | G]:
        match self.first(value):
            case Ok(found):
                named = partial(_placed, origin=self.origin(value))
                return self.second(found).failing_as(named)
            case failure:
                return Err(failure.error)


def joined[A, M, T, F, G](
    first: Callable[[A], Result[M, F]],
    second: Callable[[M], Result[T, G]],
    /,
    *,
    origin: Callable[[A], str] | None,
) -> Callable[[A], Result[T, F | G]]:
    if origin is None:
        return Both(first=first, second=second)
    return _Sourced(first=first, second=second, origin=origin)


@Extends.register
@final
@stateful
class Trip[A, E, T, F]:
    source: Callable[[], Awaitable[Result[A, E]]]
    run: Callable[[A], Result[T, F]]
    origin: Callable[[A], str] | None = None

    def extended[U, G](
        self,
        step: Callable[[T], Result[U, G] | U],
        /,
    ) -> Trip[A, E, U, F | G]:
        later = Settling(work=step)
        return Trip(
            source=self.source,
            run=joined(self.run, later, origin=self.origin),
            origin=self.origin,
        )

    async def __call__(self) -> Result[T, E | F]:
        match await self.source():
            case Ok(value):
                return await run(partial(self.run, value), catching=())
            case failure:
                return Err(failure.error)


def _tripped[A, F](
    work: Callable[[], Awaitable[Result[A, F]]] | Trip[object, F, A, F],
    /,
) -> TypeGuard[Trip[object, F, A, F]]:
    return isinstance(work, Trip)


def following[A, F, T, G](
    work: Callable[[], Awaitable[Result[A, F]]],
    ran: Callable[[A], Result[T, G]],
    /,
    *,
    origin: Callable[[A], str] | None = None,
) -> Callable[[], Awaitable[Result[T, F | G]]]:
    if _tripped(work):
        return Trip(source=work.source, run=Both(first=work.run, second=ran))
    return Trip(source=work, run=ran, origin=origin)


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
            case found:
                return cast("Result[T | U, E | F]", found)


@final
@stateful
class _Keyed[A, T, E]:
    ran: Callable[[A], Result[T, E]]

    def __call__(self, key: A, /) -> Result[tuple[A, T], E]:
        match self.ran(key):
            case Ok(value):
                return Ok((key, value))
            case failure:
                return Err(failure.error)


def _carry[A, T, E](
    ran: Callable[[A], Result[T, E]],
    waiting: Iterator[A],
    *,
    note: Callable[[Result[T, E]], object],
    most: int,
) -> Result[None, Never]:
    until = perf_counter() + _TRIP_SECONDS
    for value in islice(waiting, most):
        found = ran(value)
        _ = note(found)
        match found:
            case Ok() if perf_counter() < until:
                pass
            case _:
                break
    return Ok(None)


def _most(sharing: Sharing | None, /, *, total: int, left: int) -> int:
    if sharing is None:
        return 1
    return total if sharing.every else total - left + 1


@Fuses.register
@final
@stateful
class Observing[A, T, E]:
    ran: Callable[[A], Result[T, E]]
    origin: Callable[[A], str] | None = None

    def __call__(self, value: A, /) -> Effect[T, E]:
        work = partial(self.ran, value)
        return Effect(partial(run, work, catching=()))

    def after[F](
        self,
        work: Callable[[], Awaitable[Result[A, F]]],
        /,
    ) -> Callable[[], Awaitable[Result[T, E | F]]]:
        return following(work, self.ran, origin=self.origin)

    def then[U, F](
        self,
        later: Observing[T, U, F],
        /,
    ) -> Observing[A, U, E | F]:
        return Observing(
            ran=joined(self.ran, later.ran, origin=self.origin),
            origin=self.origin,
        )

    def keyed(self) -> Observing[A, tuple[A, T], E]:
        return Observing(ran=_Keyed(ran=self.ran))

    def recovered[X, Rest, U, F](
        self: Observing[A, T, X | Rest],
        kind: type[X],
        /,
        *,
        handle: Result[U, F],
    ) -> Observing[A, T | U, Rest | F]:
        return Observing(
            ran=_Recovered[A, T, Rest, X, U, F](
                ran=self.ran, kind=kind, handle=handle
            )
        )

    async def over(
        self,
        values: Iterable[A],
        /,
        *,
        sharing: Sharing | None,
    ) -> AsyncGenerator[Result[T, E]]:
        items = FrozenList.of(values)
        waiting = iter(items)
        while left := length_hint(waiting):
            carried = list[Result[T, E]]()
            most = _most(sharing, total=len(items), left=left)
            trip = partial(
                _carry, self.ran, waiting, note=carried.append, most=most
            )
            ended = await run(trip, catching=Exception)
            for found in carried:
                yield found
            match ended:
                case Err(error):
                    raise error
                case _:
                    pass


def observing[A, T, X: Exception, E = Never](
    work: Callable[[A], Result[T, E] | T],
    /,
    *,
    catching: Catch[X],
    origin: Callable[[A], str] | None = None,
) -> Observing[A, T, E | X]:
    return Observing(ran=guarded(catching)(work), origin=origin)
