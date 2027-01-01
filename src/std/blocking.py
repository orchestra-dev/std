from functools import partial
from typing import Concatenate, Final, Never, TypeGuard, final, overload
lazy from collections.abc import Awaitable, Callable, Sequence

from anyio.to_thread import run_sync

from std import result, stream
from std._scope import real_work
from std._shapes import takes_one_input
from std._steps import Configures, Fuses, Ready
from std.effect import Catch, Effect
from std.record import stateful
from std.result import Err, Ok, Result, outcome


async def _run[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X]
) -> Result[T, E | X]:
    with real_work():
        try:
            value = await run_sync(work)
        except catching as error:
            return Err(error)
        return outcome(value)


@overload
def call[T, E = Never](
    work: Callable[[], Result[T, E] | T],
) -> Effect[T, E]: ...


@overload
def call[T, X: Exception, E = Never](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X]
) -> Effect[T, E | X]: ...


def call[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X] = ()
) -> Effect[T, E | X]:
    return Effect(partial(_run, work, catching=catching))


@final
@stateful
class _Both[A, M, T, F, G]:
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
class _Trip[A, E, T, F]:
    source: Callable[[], Awaitable[Result[A, E]]]
    run: Callable[[A], Result[T, F]]

    async def __call__(self) -> Result[T, E | F]:
        match await self.source():
            case Ok(value):
                return await _run(partial(self.run, value), catching=())
            case failure:
                return Err(failure.error)


def _tripped[A, F](
    work: Callable[[], Awaitable[Result[A, F]]] | _Trip[object, F, A, F], /
) -> TypeGuard[_Trip[object, F, A, F]]:
    return isinstance(work, _Trip)


def _guarded[X: Exception](caught: Catch[X], /) -> result.Catching[X]:
    if isinstance(caught, tuple):
        return result.catching(*caught)
    return result.catching(caught)


@Fuses.register
@final
@stateful
class _Stage[A, T, E, X: Exception]:
    work: Callable[[A], Result[T, E] | T]
    catching: Catch[X]

    def __call__(self, value: A, /) -> Effect[T, E | X]:
        return call(partial(self.work, value), catching=self.catching)

    def ran(self, value: A, /) -> Result[T, E | X]:
        return _guarded(self.catching)(self.work)(value)

    def after[F](
        self, work: Callable[[], Awaitable[Result[A, F]]], /
    ) -> Callable[[], Awaitable[Result[T, E | X | F]]]:
        if _tripped(work):
            return _Trip(
                source=work.source, run=_Both(first=work.run, second=self.ran)
            )
        return _Trip(source=work, run=self.ran)


@Fuses.register
@Configures.register
@final
@stateful
class _Configurable[A, **P, T, E, X: Exception]:
    work: (
        Ready[A, P, Result[T, E] | T]
        | Callable[Concatenate[A, P], Result[T, E] | T]
    )
    catching: Catch[X]

    def __call__(
        self, value: A, /, *args: P.args, **kwargs: P.kwargs
    ) -> Effect[T, E | X]:
        return self.bound(*args, **kwargs)(value)

    def bound(self, *args: P.args, **kwargs: P.kwargs) -> _Stage[A, T, E, X]:
        return _Stage(
            work=partial(self.work, *args, **kwargs), catching=self.catching
        )

    def after[F](
        self, work: Callable[[], Awaitable[Result[A, F]]], /
    ) -> Callable[[], Awaitable[Result[T, E | X | F]]]:
        return _Stage(work=partial(self.work), catching=self.catching).after(
            work
        )


def stage[A, T, X: Exception, E = Never](
    work: Callable[[A], Result[T, E] | T], /, *, catching: Catch[X]
) -> Callable[[A], Effect[T, E | X]]:
    return _Stage(work=work, catching=catching)


@final
class _Step[X: Exception = Never]:
    __slots__: Sequence[str] = ("_catching",)

    def __init__(self, catching: Catch[X] = (), /) -> None:
        self._catching: Final = catching

    @overload
    def __call__[Y: Exception](self, /, *, catching: Catch[Y]) -> _Step[Y]: ...

    @overload
    def __call__[A, **P, T, E = Never](
        self, work: Ready[A, P, Result[T, E] | T], /
    ) -> stream.Step[A, P, T, E | X]: ...

    @overload
    def __call__[A, **P, T, E = Never](
        self, work: Callable[Concatenate[A, P], Result[T, E] | T], /
    ) -> stream.Settings[A, P, T, E | X]: ...

    def __call__[A, **P, T, E, Y: Exception](
        self,
        work: Ready[A, P, Result[T, E] | T]
        | Callable[Concatenate[A, P], Result[T, E] | T]
        | None = None,
        /,
        *,
        catching: Catch[Y] = (),
    ) -> (
        _Step[Y] | stream.Step[A, P, T, E | X] | stream.Settings[A, P, T, E | X]
    ):
        if work is None:
            return _Step(catching)
        made = _Configurable(work=work, catching=self._catching)
        if takes_one_input(work):
            return stream.Step(made)
        return stream.Settings(work=made)


step: Final[_Step[Never]] = _Step()
