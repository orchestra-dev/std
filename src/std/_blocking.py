from functools import partial
from typing import Never, overload
lazy from collections.abc import Callable

from anyio.to_thread import run_sync

from std._scope import real_work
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
