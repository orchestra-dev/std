from asyncio import CancelledError, Event, get_running_loop, sleep
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
)
from functools import partial, wraps
from operator import not_
from types import NotImplementedType
from typing import Final, Never, TypeIs, final, overload
lazy from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
lazy from io import TextIOWrapper
lazy from os import PathLike

from anyio import BrokenResourceError, EndOfStream
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

import std.effect
from std._consume import (
    Collect,
    FindWhere,
    Reflected,
    Subscription,
    materialized,
)
from std._placement import placed_call
from std._reads import take_read_lane
from std._scope import (
    before_deadline,
    finalized,
    memory_channel,
    no_attributes,
    task_group,
)
from std.collections import FrozenList, FrozenOrderedDict, OrderedMapping
from std.effect import (
    Attribute,
    Effect,
    IndependentRead,
    Scope,
    TimedOut,
    Tracer,
    entered,
    settled,
    threaded,
)
from std.record import record
from std.result import Err, Ok, Result

type _Operand[T, E, R] = Stream[T, E, R] | Effect[T, E, R] | Result[T, E]
type _Step[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Continuation[A, U, F] = Callable[
    [A],
    Awaitable[_Operand[U, F, object] | U] | Result[U, F] | Effect[U, F, object],
]
type _Around = Callable[
    [Effect[None, object, object]], Effect[object, object, object]
]

type _Reads[T, E, R] = Callable[[], Iterator[Effect[T, E, R]]]

_block_size: Final = 1 << 16


@final
class Stream[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_reads", "_subscription")
    _subscription: Final[Subscription[T, E]]

    def __init__(
        self,
        subscription: Subscription[T, E],
        /,
        *,
        _reads: _Reads[T, E, R] | None = None,
    ) -> None:
        self._subscription = subscription
        self._reads: Final = _reads

    def subscribed(
        self,
    ) -> AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]:
        return _around(self._subscription)

    def _consumed[U, F](
        self,
        consume: Callable[
            [AsyncIterator[Result[T, E]]], Awaitable[Result[U, F]]
        ],
        /,
    ) -> Effect[U, F, R]:
        async def reduced() -> Result[U, F]:
            async with self._subscription() as items:
                return await consume(items)

        return std.effect.scoped(Effect(reduced))

    @overload
    def __xor__(self, finish: Collect, /) -> Effect[FrozenList[T], E, R]: ...

    @overload
    def __xor__[F](self, finish: FindWhere[T, F], /) -> Effect[T, E | F, R]: ...

    @overload
    def __xor__[U, F = Never, S = Never](
        self,
        finish: Callable[[FrozenList[T]], Effect[U, F, S] | Result[U, F]],
        /,
    ) -> Effect[U, E | F, R | S]: ...

    @overload
    def __xor__[U, F = Never, S = Never](
        self,
        finish: Callable[[FrozenList[T]], Effect[U, F, S] | Result[U, F] | U],
        /,
    ) -> Effect[U, E | F, R | S]: ...

    def __xor__[F](
        self,
        finish: Collect
        | FindWhere[T, F]
        | Callable[[FrozenList[T]], object]
        | Reflected,
        /,
    ) -> NotImplementedType | Effect[object, object, object]:
        match finish:
            case Collect():
                return self._consumed(materialized)
            case FindWhere():
                return self._consumed(finish.matching)
            case _ if callable(finish):
                return self._consumed(materialized) >> finish
            case _:
                return NotImplemented

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, step: Callable[[T], Stream[U, F, S]] | Stream[U, F, S]
    ) -> Stream[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, step: Callable[[T], _Operand[U, F, S] | U] | _Operand[U, F, S]
    ) -> Stream[U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self, step: Callable[[T], _Operand[U, F, S] | U] | _Operand[U, F, S]
    ) -> Stream[U, E | F, R | S]:
        if self._reads is not None and _independent(step):
            reads = partial(_mapped_reads, self._reads, step=step)
            return Stream(partial(_read_items, reads), _reads=reads)
        return Stream(
            partial(
                _bound,
                self._subscription,
                success=partial(_following, step=step),
                failure=Err,
            )
        )

    @overload
    def __or__[U, F = Never, S = Never](
        self, handle: Callable[[E], _Operand[U, F, S]] | _Operand[U, F, S]
    ) -> Stream[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self, handle: Callable[[E], _Operand[U, F, S] | U] | _Operand[U, F, S]
    ) -> Stream[T | U, F, R | S]: ...

    def __or__[U, F, S](
        self, handle: Callable[[E], _Operand[U, F, S] | U] | _Operand[U, F, S]
    ) -> Stream[T | U, F, R | S]:
        return Stream(
            partial(
                _bound,
                self._subscription,
                success=Ok,
                failure=partial(_following, step=handle),
            )
        )

    def __add__[U, F = Never, S = Never](
        self, other: _Operand[U, F, S]
    ) -> Stream[T | U, E | F, R | S]:
        return Stream(
            partial(
                _union, self._subscription, other=streamed(other)._subscription
            )
        )

    def on[X](self, kind: type[X]) -> _On[T, E, R, X]:
        return _On(self._subscription, kind=kind)

    def merged(self) -> Stream[T | E, Never, R]:
        return Stream(partial(_merged, self._subscription))

    def failing_as[F](self, convert: Callable[[E], F]) -> Stream[T, F, R]:
        return self | partial(_converted, convert=convert)

    def on_success[F = Never, S = Never](
        self, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        return Stream(
            partial(
                _bound,
                self._subscription,
                success=partial(_succeeded, step=step),
                failure=Err,
            )
        )

    def on_failure[F = Never, S = Never](
        self, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        return Stream(
            partial(
                _bound,
                self._subscription,
                success=Ok,
                failure=partial(_failed_after, step=step),
            )
        )

    def limited(self, *, seconds: float) -> Stream[T, E | TimedOut, R]:
        return Stream(
            partial(_limited_stream, self._subscription, seconds=seconds)
        )

    def ensuring[S = Never](
        self, cleanup: Effect[object, Never, S]
    ) -> Stream[T, E, R | S]:
        return Stream(partial(_ensured, self._subscription, cleanup=cleanup))

    def traced(
        self,
        name: str,
        /,
        *,
        attributes: Mapping[str, Attribute] = no_attributes,
    ) -> Stream[T, E, R | Tracer]:
        return Stream(
            partial(
                _around,
                self._subscription,
                around=partial(
                    _traced,
                    name=name,
                    attributes=FrozenOrderedDict.of(attributes),
                ),
            )
        )

    def taken(self, count: int, /) -> Stream[T, E, R]:
        return Stream(
            partial(
                _filtered,
                self._subscription,
                transform=partial(_up_to, count=count),
            )
        )

    def kept(self, keeps: Callable[[T], bool], /) -> Stream[T, E, R]:
        return Stream(
            partial(
                _filtered,
                self._subscription,
                transform=partial(_kept, keeps=keeps),
            )
        )

    def chunked(self, size: int, /) -> Stream[FrozenList[T], E, R]:
        return Stream(
            partial(
                _filtered,
                self._subscription,
                transform=partial(_chunked, size=size),
            )
        )

    def until(self, stops: Callable[[T], bool], /) -> Stream[T, E, R]:
        return Stream(
            partial(
                _filtered,
                self._subscription,
                transform=partial(_until, stops=stops),
            )
        )


@final
class _On[T, E, R, X]:
    __slots__: Sequence[str] = ("_found", "_kind")

    def __init__(self, found: Subscription[T, E], /, *, kind: type[X]) -> None:
        self._found: Final[Subscription[T, E]] = found
        self._kind: Final[type[X]] = kind

    @overload
    def __or__[U, F = Never, S = Never](
        self: _On[T, X, R, X],
        handle: Callable[[X], _Operand[U, F, S] | U] | _Operand[U, F, S],
    ) -> Stream[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], _Operand[U, F, S] | U] | _Operand[U, F, S],
    ) -> Stream[T | U, F | Rest, R | S]: ...

    def __or__[U, F, S, Rest](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], _Operand[U, F, S] | U] | _Operand[U, F, S],
    ) -> Stream[T | U, F | Rest, R | S]:
        return Stream(
            partial(
                _bound,
                self._found,
                success=Ok,
                failure=partial(_caught, kind=self._kind, handle=handle),
            )
        )


@final
@record
class _Ended: ...


_ended: Final = _Ended()


def _independent[A, T, E, R](
    step: _Step[A, T, E, R],
) -> TypeIs[IndependentRead[A, T, E, R]]:
    return isinstance(step, IndependentRead)


def _mapped_reads[A, U, E, F, R, S](
    reads: _Reads[A, E, R], *, step: IndependentRead[A, U, F, S]
) -> Iterator[Effect[U, E | F, R | S]]:
    return (work >> step for work in reads())


async def _read_from[T, E](
    reads: Iterator[Effect[T, E, object]],
) -> AsyncGenerator[Result[T, E]]:
    for work in reads:
        yield await work


@asynccontextmanager
async def _read_items[T, E](
    reads: _Reads[T, E, object],
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    source = partial(_source, partial(_read_from, reads()))
    lane = take_read_lane()
    try:
        subscription = (
            _union(source, other=source) if lane is not None else source()
        )
        async with subscription as items:
            yield items
    finally:
        if lane is not None:
            lane.clear()


def _given_operand[A, U, F, S](
    step: _Step[A, U, F, S],
) -> TypeIs[_Operand[U, F, S]]:
    return isinstance(step, Stream | Effect | Ok | Err)


async def _once[T, E](
    found: Awaitable[Result[T, E]],
) -> AsyncGenerator[Result[T, E]]:
    yield await found


async def _values[T](values: Iterable[T]) -> AsyncGenerator[Result[T, Never]]:
    for value in values:
        yield await sleep(0, Ok(value))


def _settled_inputs[T](values: Iterable[T]) -> Iterator[Effect[T]]:
    return (settled(Ok(value)) for value in values)


@overload
def streamed[T, E = Never, R = Never](
    found: _Operand[T, E, R], /
) -> Stream[T, E, R]: ...


@overload
def streamed[T](found: Collection[T], /) -> Stream[T]: ...


def streamed[T, E, R](
    found: _Operand[T, E, R] | Iterable[T], /
) -> Stream[T, E, R]:
    match found:
        case Stream():
            return found
        case Effect() | Ok() | Err():
            return Stream(partial(_source, partial(_once, found)))
        case _:
            return Stream(
                partial(_source, partial(_values, found)),
                _reads=partial(_settled_inputs, found)
                if type(found) in {FrozenList, range, tuple}
                else None,
            )


def stream[**P, T, E](
    work: Callable[P, AsyncGenerator[Result[T, E]]],
) -> Callable[P, Stream[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Stream[T, E]:
        return Stream(partial(_source, partial(work, *args, **kwargs)))

    return made


async def _following[A, U, F, S](
    given: A, *, step: _Step[A, U, F, S]
) -> _Operand[U, F, S] | U:
    if _given_operand(step):
        return step
    placed = placed_call(given, step=step)
    return await placed if placed is not None else step(given)


@asynccontextmanager
async def _merged[T, E](
    subscription: Subscription[T, E],
) -> AsyncGenerator[AsyncIterator[Ok[T | E]]]:
    async with (
        subscription() as items,
        aclosing(item.merged() async for item in items) as merged,
    ):
        yield merged


def _converted[E, F](error: E, *, convert: Callable[[E], F]) -> Err[F]:
    return Err(convert(error))


def _succeeded[T, F, S](
    value: T, *, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
) -> Effect[T, F, S]:
    return settled(Ok(value)).on_success(step)


def _failed_after[E, F, S](
    error: E, *, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
) -> Effect[Never, E | F, S]:
    return settled(Err(error)).on_failure(step)


async def _caught[X, U, F, Rest](
    error: X | Rest, *, kind: type[X], handle: _Step[X, U, F, object]
) -> _Operand[U, F | Rest, object] | U:
    match Err(error).on(kind) | partial(_handling, handle=handle):
        case Ok(work):
            return await work
        case failure:
            return Err(failure.error)


def _handling[X, U, F](
    error: X, *, handle: _Step[X, U, F, object]
) -> Awaitable[_Operand[U, F, object] | U]:
    return _following(error, step=handle)


async def _continued[A, X, U, F](
    item: Result[A, X],
    *,
    success: _Continuation[A, U, F],
    failure: _Continuation[X, U, F],
) -> _Operand[U, F, object] | U:
    match item:
        case Ok(value):
            return await success(value)
        case _:
            return await failure(item.error)


@asynccontextmanager
async def _source[T, E](
    work: Callable[[], AsyncGenerator[Result[T, E]]],
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    async with (
        aclosing(work()) as pulled,
        aclosing(_through_failure(pulled)) as items,
    ):
        yield items


async def _through_failure[T, E](
    items: AsyncIterator[Result[T, E]],
) -> AsyncGenerator[Result[T, E]]:
    async for item in items:
        yield item
        if isinstance(item, Err):
            return


def _is_stream[T, E](
    found: _Operand[T, E, object] | T,
) -> TypeIs[Stream[T, E, object]]:
    return isinstance(found, Stream)


def _is_single[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> TypeIs[Effect[T, E, object] | Result[T, E]]:
    return isinstance(found, Effect | Ok | Err)


async def _bound_items[A, X, U, F](
    items: AsyncIterator[Result[A, X]],
    *,
    success: _Continuation[A, U, F],
    failure: _Continuation[X, U, F],
    inner: AsyncExitStack[bool | None],
) -> AsyncGenerator[Result[U, F]]:
    async for item in items:
        following = await _continued(item, success=success, failure=failure)
        async for result in _resolved(following, inner=inner):
            yield result
            if isinstance(result, Err):
                return


async def _resolved[T, E](
    found: _Operand[T, E, object] | T, *, inner: AsyncExitStack[bool | None]
) -> AsyncGenerator[Result[T, E]]:
    if _is_stream(found):
        opened = await inner.enter_async_context(found.subscribed())
        async for item in opened:
            yield item
        await inner.aclose()
    else:
        yield await _single(found)


async def _single[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> Result[T, E]:
    if _is_single(found):
        return await found
    return Ok(found)


@asynccontextmanager
async def _bound[A, X, U, F](
    subscription: Subscription[A, X],
    *,
    success: _Continuation[A, U, F],
    failure: _Continuation[X, U, F],
) -> AsyncGenerator[AsyncIterator[Result[U, F]]]:
    async with subscription() as items, AsyncExitStack() as inner:
        following = _bound_items(
            items, success=success, failure=failure, inner=inner
        )
        async with aclosing(following) as opened:
            yield opened


async def _until[T, E](
    items: AsyncIterator[Result[T, E]], *, stops: Callable[[T], bool]
) -> AsyncGenerator[Result[T, E]]:
    async for item in items:
        yield item
        if isinstance(item, Ok) and stops(item.value):
            return


async def _kept[T, E](
    items: AsyncIterator[Result[T, E]], *, keeps: Callable[[T], bool]
) -> AsyncGenerator[Result[T, E]]:
    async for item in items:
        if isinstance(item, Err) or keeps(item.value):
            yield item


async def _up_to[T, E](
    pulled: AsyncIterator[Result[T, E]], *, count: int
) -> AsyncGenerator[Result[T, E]]:
    for _ in range(count):
        if isinstance(item := await anext(pulled, _ended), _Ended):
            return
        yield item


def _grouped[T, E](
    chunk: Sequence[Result[T, E]],
) -> Iterator[Result[FrozenList[T], E]]:
    if values := FrozenList(
        item.value for item in chunk if isinstance(item, Ok)
    ):
        yield Ok(values)
    yield from (Err(item.error) for item in chunk if isinstance(item, Err))


@asynccontextmanager
async def _filtered[T, E, U, F](
    subscription: Subscription[T, E],
    *,
    transform: Callable[
        [AsyncIterator[Result[T, E]]], AsyncGenerator[Result[U, F]]
    ],
) -> AsyncGenerator[AsyncIterator[Result[U, F]]]:
    async with subscription() as items, aclosing(transform(items)) as filtered:
        yield filtered


async def _chunked[T, E](
    items: AsyncIterator[Result[T, E]], *, size: int
) -> AsyncGenerator[Result[FrozenList[T], E]]:
    while chunk := [item async for item in _up_to(items, count=size)]:
        for grouped in _grouped(chunk):
            yield grouped


@asynccontextmanager
async def _limited_stream[T, E](
    subscription: Subscription[T, E], *, seconds: float
) -> AsyncGenerator[AsyncIterator[Result[T, E | TimedOut]]]:
    async with (
        _around(subscription) as items,
        aclosing(_limited(items, seconds=seconds)) as limited,
    ):
        yield limited


async def _limited[T, E](
    items: AsyncIterator[Result[T, E]], *, seconds: float
) -> AsyncGenerator[Result[T, E | TimedOut]]:
    deadline = get_running_loop().time() + seconds
    while not isinstance(
        item := await before_deadline(
            anext(items, _ended),
            seconds=deadline - get_running_loop().time(),
            otherwise=Err(TimedOut(seconds=seconds)),
        ),
        _Ended,
    ):
        yield item
        if isinstance(item, Err):
            return


@asynccontextmanager
async def _ensured[T, E](
    subscription: Subscription[T, E], *, cleanup: Effect[object, Never, object]
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    try:
        async with subscription() as items:
            yield items
    finally:
        await finalized(cleanup)


def _traced(
    found: Effect[None, object, object],
    *,
    name: str,
    attributes: OrderedMapping[str, Attribute],
) -> Effect[None, object, object]:
    return found.traced(name, attributes=attributes)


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
            if isinstance(item, Err):
                return Err(item.error)
            if await anext(requests, _ended) is _ended:
                break
    return Ok(None)


async def _serve[T, E](
    subscription: Subscription[T, E],
    *,
    around: _Around | None,
    requests: MemoryObjectReceiveStream[None],
    supply: MemoryObjectSendStream[Result[T, E]],
) -> None:
    with requests, supply:
        work = partial(_supply, subscription, requests=requests, supply=supply)
        if around is None:
            _ = await work()
        else:
            _ = await around(Effect(work))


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
            if isinstance(item, Err):
                return
    except BrokenResourceError, EndOfStream:
        return
    except CancelledError:
        pending.set()
        raise


@asynccontextmanager
async def _around[T, E](
    subscription: Subscription[T, E], *, around: _Around | None = None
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


@overload
def scoped[T, E, Rest = Never](
    found: Stream[T, E, Scope | Rest],
) -> Stream[T, E, Rest]: ...


@overload
def scoped[T, E, Rest = Never](
    found: Effect[T, E, Scope | Rest],
) -> Effect[T, E, Rest]: ...


def scoped[T, E, Rest](
    found: Stream[T, E, Scope | Rest] | Effect[T, E, Scope | Rest],
) -> Stream[T, E, Rest] | Effect[T, E, Rest]:
    match found:
        case Stream():
            return Stream(
                partial(_around, found.subscribed, around=std.effect.scoped)
            )
        case _:
            return std.effect.scoped(found)


async def _offer[T, E](
    subscription: Subscription[T, E],
    *,
    supply: MemoryObjectSendStream[Result[T, E]],
) -> None:
    with supply:
        async with subscription() as items:
            async for item in items:
                await supply.send(item)


@asynccontextmanager
async def _union[T, E](
    subscription: Subscription[T, E], *, other: Subscription[T, E]
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    channel: tuple[
        MemoryObjectSendStream[Result[T, E]],
        MemoryObjectReceiveStream[Result[T, E]],
    ] = memory_channel()
    send, receive = channel
    with send, receive:
        async with task_group() as group:
            _ = group.start_soon(
                partial(_offer, subscription, supply=send.clone())
            )
            _ = group.start_soon(partial(_offer, other, supply=send.clone()))
            send.close()
            async with aclosing(_through_failure(receive)) as items:
                try:
                    yield items
                finally:
                    group.cancel()


async def _repeated[T, E](
    found: Effect[T, E, object],
) -> AsyncGenerator[Result[T, E]]:
    while True:
        yield await found


def _blocks(
    file: TextIOWrapper, *, block_size: int
) -> Stream[Sequence[str], OSError]:
    read = threaded(partial(file.readlines, block_size), catching=OSError)
    return Stream(partial(_source, partial(_repeated, read))).until(not_)


def _unterminated(block: Sequence[str]) -> Stream[str]:
    return streamed(FrozenList(line.removesuffix("\n") for line in block))


def file_lines(
    path: str | PathLike[str], /, *, block_size: int = _block_size
) -> Stream[str, OSError]:
    opened = entered(partial(open, path, encoding="utf-8"), catching=OSError)
    blocks = streamed(opened) >> partial(_blocks, block_size=block_size)
    return scoped(blocks) >> _unterminated
