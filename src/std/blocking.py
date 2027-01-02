from functools import partial
from typing import Concatenate, Final, Never, final, overload
lazy from collections.abc import Awaitable, Callable, Sequence

from std import stream
from std._shapes import takes_one_input
from std._steps import Configures, Fuses, Ready
from std._trips import following, guarded, run
from std.effect import Catch, Effect
from std.record import stateful
from std.result import Result


@overload
def call[T, E = Never](
    work: Callable[[], Result[T, E] | T],
) -> Effect[T, E]: ...


@overload
def call[T, X: Exception, E = Never](
    work: Callable[[], Result[T, E] | T],
    *,
    catching: Catch[X],
) -> Effect[T, E | X]: ...


def call[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T],
    *,
    catching: Catch[X] = (),
) -> Effect[T, E | X]:
    return Effect(partial(run, work, catching=catching))


@Fuses.register
@stateful
class _Stage[A, T, E, X: Exception]:
    work: Callable[[A], Result[T, E] | T]
    catching: Catch[X]

    def __call__(self, value: A, /) -> Effect[T, E | X]:
        return call(partial(self.work, value), catching=self.catching)

    def ran(self, value: A, /) -> Result[T, E | X]:
        return guarded(self.catching)(self.work)(value)

    def after[F](
        self,
        work: Callable[[], Awaitable[Result[A, F]]],
        /,
    ) -> Callable[[], Awaitable[Result[T, E | X | F]]]:
        return following(work, self.ran)


@Fuses.register
@Configures.register
@stateful
class _Configurable[A, **P, T, E, X: Exception]:
    work: (
        Ready[A, P, Result[T, E] | T]
        | Callable[Concatenate[A, P], Result[T, E] | T]
    )
    catching: Catch[X]

    def __call__(
        self,
        value: A,
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Effect[T, E | X]:
        return call(
            partial(self.work, value, *args, **kwargs), catching=self.catching
        )

    def bound(self, *args: P.args, **kwargs: P.kwargs) -> _Stage[A, T, E, X]:
        return _Stage(
            work=partial(self.work, *args, **kwargs), catching=self.catching
        )

    def after[F](
        self,
        work: Callable[[], Awaitable[Result[A, F]]],
        /,
    ) -> Callable[[], Awaitable[Result[T, E | X | F]]]:
        return _Stage(work=partial(self.work), catching=self.catching).after(
            work
        )


def stage[A, T, X: Exception, E = Never](
    work: Callable[[A], Result[T, E] | T],
    /,
    *,
    catching: Catch[X],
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
        self,
        work: Ready[A, P, Result[T, E] | T],
        /,
    ) -> stream.Step[A, P, T, E | X]: ...

    @overload
    def __call__[A, **P, T, E = Never](
        self,
        work: Callable[Concatenate[A, P], Result[T, E] | T],
        /,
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
