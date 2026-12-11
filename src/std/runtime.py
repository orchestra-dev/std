import asyncio
from typing import overload

from std.effect import Effect, Provides
from std.result import Result


async def _ran[T, E](found: Effect[T, E, object]) -> Result[T, E]:
    return await found


@overload
def run[T, E](found: Effect[T, E]) -> Result[T, E]: ...


@overload
def run[T, E, R](
    found: Effect[T, E, R], *, services: Provides[R]
) -> Result[T, E]: ...


def run[T, E, R](
    found: Effect[T, E, R], *, services: Provides[R] | None = None
) -> Result[T, E]:
    return asyncio.run(_ran(services(found) if services is not None else found))
