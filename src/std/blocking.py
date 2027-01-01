from functools import partial, wraps
from typing import Concatenate, Final, Never, final, overload
lazy from collections.abc import Callable, Sequence

from anyio.to_thread import run_sync

from std import stream
from std._scope import real_work
from std._steps import Ready
from std.effect import Catch, Effect
from std.result import Err, Result, outcome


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
        caught = self._catching

        @wraps(work)
        def made(
            value: A, /, *args: P.args, **kwargs: P.kwargs
        ) -> Effect[T, E | X]:
            return call(partial(work, value, *args, **kwargs), catching=caught)

        return stream.step(made)


step: Final[_Step[Never]] = _Step()
