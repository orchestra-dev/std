from asyncio import CancelledError, Event
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from functools import partial
from typing import Final, Never
lazy from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
)

from anyio import BrokenResourceError, EndOfStream
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from std._consume import Sharing, Subscription, shared
from std._scope import memory_channel, scope_work, task_group
from std.effect import Effect, Scope
from std.result import Err, Ok, Result

type _Around[E] = Callable[[Effect[None, E, object]], Effect[object, E, object]]
_ended: Final = sentinel("_ended")


def effect_scope[T, E, Rest = Never](
    found: Effect[T, E, Scope | Rest],
) -> Effect[T, E, Rest]:
    return Effect(scope_work(found))


@asynccontextmanager
async def wanting[T, E](
    subscription: Subscription[T, E],
    *,
    sharing: Sharing | None,
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    async with AsyncExitStack() as opened:
        wanted = shared.set(sharing)
        try:
            items = await opened.enter_async_context(subscription())
        finally:
            shared.reset(wanted)
        yield items


def consumed[T, E, U, F](
    subscription: Subscription[T, E],
    *,
    by: Callable[[AsyncIterator[Result[T, E]]], Awaitable[Result[U, F]]],
    sharing: Sharing | None = None,
) -> Effect[U, F]:
    async def reduced() -> Result[U, F]:
        async with wanting(subscription, sharing=sharing) as items:
            return await by(items)

    return effect_scope(Effect(reduced))


async def _supply[T, E](
    subscription: Subscription[T, E],
    *,
    requests: MemoryObjectReceiveStream[None],
    supply: MemoryObjectSendStream[Result[T, E]],
) -> Result[None, E]:
    if await anext(requests, _ended) is _ended:
        return Ok(None)
    async with subscription() as items:
        async for item in items:
            await supply.send(item)
            match item:
                case Err(error):
                    return Err(error)
                case _:
                    if await anext(requests, _ended) is _ended:
                        break
    return Ok(None)


async def _serve[T, E](
    subscription: Subscription[T, E],
    *,
    around: _Around[E] | None,
    requests: MemoryObjectReceiveStream[None],
    supply: MemoryObjectSendStream[Result[T, E]],
) -> None:
    with requests, supply:
        started = Event()

        async def work() -> Result[None, E]:
            started.set()
            return await _supply(subscription, requests=requests, supply=supply)

        if around is None:
            _ = await work()
        else:
            result = await around(Effect(work))
            match result:
                case Err(error) if (
                    not started.is_set()
                    and await anext(requests, _ended) is not _ended
                ):
                    await supply.send(Err(error))
                case _:
                    pass


def _ends(item: Result[object, object], /) -> bool:
    match item:
        case Err():
            return True
        case _:
            return False


async def _requested[T, E](
    supply: MemoryObjectReceiveStream[Result[T, E]],
    *,
    request: MemoryObjectSendStream[None],
    pending: Event,
) -> AsyncGenerator[Result[T, E]]:
    try:
        while True:
            await request.send(None)
            item = await supply.receive()
            yield item
            if _ends(item):
                return
    except BrokenResourceError, EndOfStream:
        return
    except CancelledError:
        pending.set()
        raise


@asynccontextmanager
async def managed[T, E](
    subscription: Subscription[T, E],
    *,
    around: _Around[E] | None = None,
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    request_channel: tuple[
        MemoryObjectSendStream[None], MemoryObjectReceiveStream[None]
    ] = memory_channel()
    request, requests = request_channel
    channel: tuple[
        MemoryObjectSendStream[Result[T, E]],
        MemoryObjectReceiveStream[Result[T, E]],
    ] = memory_channel()
    send, receive = channel
    with request, requests, send, receive:
        async with task_group() as group:
            _ = group.start_soon(
                partial(
                    _serve,
                    subscription,
                    around=around,
                    requests=requests,
                    supply=send,
                )
            )
            pending = Event()
            async with aclosing(
                _requested(receive, request=request, pending=pending)
            ) as items:
                try:
                    yield items
                finally:
                    request.close()
                    if pending.is_set():
                        group.cancel()


def in_scope[T, E](subscription: Subscription[T, E], /) -> Subscription[T, E]:
    return partial(managed, subscription, around=effect_scope)
