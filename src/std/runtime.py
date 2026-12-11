import asyncio
from typing import Never, overload

from std.effect import Effect
from std.result import Ok, Result


async def _ran[T, E](found: Effect[T, E]) -> Result[T, E]:
    return await found


@overload
def run[T](found: Effect[T, Never]) -> Ok[T]: ...


@overload
def run[T, E](found: Effect[T, E]) -> Result[T, E]: ...


def run[T, E](found: Effect[T, E]) -> Result[T, E]:
    return asyncio.run(_ran(found))
