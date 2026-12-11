import asyncio

from std.effect import Effect
from std.result import Result


async def _ran[T, E](found: Effect[T, E]) -> Result[T, E]:
    return await found


def run[T, E](found: Effect[T, E]) -> Result[T, E]:
    return asyncio.run(_ran(found))
