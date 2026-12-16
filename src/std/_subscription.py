lazy from collections.abc import AsyncIterator, Awaitable, Callable

from std._consume import Subscription
from std.effect import Effect, scoped
from std.result import Result


def consumed[T, E, U, F](
    subscription: Subscription[T, E],
    *,
    by: Callable[[AsyncIterator[Result[T, E]]], Awaitable[Result[U, F]]],
) -> Effect[U, F]:
    async def reduced() -> Result[U, F]:
        async with subscription() as items:
            return await by(items)

    return scoped(Effect(reduced))
