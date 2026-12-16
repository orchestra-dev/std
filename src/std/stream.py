from asyncio import CancelledError, Event, get_running_loop, sleep
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
)
from functools import partial, wraps
from itertools import repeat
from operator import not_
from types import NotImplementedType
from typing import Final, Never, TypeGuard, TypeIs, final, overload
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
lazy from _typeshed import DataclassInstance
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
from std._scope import (
    before_deadline,
    memory_channel,
    no_attributes,
    task_group,
)
from std.collections import FrozenList, OrderedCollection
from std.effect import (
    Attribute,
    Effect,
    Provides,
    Scope,
    TimedOut,
    Tracer,
    entered,
    settled,
    threaded,
)
from std.record import record
from std.result import Err, Ok, ReflectedShift, Result

type _Operand[T, E, R] = Stream[T, E, R] | Effect[T, E, R] | Result[T, E]
type _Step[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Each[A, X, U, F] = Callable[
    [Effect[A, X]], Effect[_Joining[U, F] | U, F, object]
]
type _Around[E] = Callable[[Effect[None, E, object]], Effect[object, E, object]]

type _Reads[T, E, R] = Callable[[], Iterator[Effect[T, E, R]]]

_block_size: Final = 1 << 16


@final
class Stream[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_subscription",)
    _subscription: Final[Subscription[T, E]]

    def __init__(self, subscription: Subscription[T, E], /) -> None:
        self._subscription = subscription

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

    def __xor__[F](
        self,
        finish: Collect | FindWhere[T, F] | Reflected,
        /,
    ) -> NotImplementedType | Effect[object, object, object]:
        match finish:
            case Collect():
                return self._consumed(materialized)
            case FindWhere():
                return self._consumed(finish.matching)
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
        self,
        step: Callable[[T], _Operand[U, F, S] | U]
        | _Operand[U, F, S]
        | ReflectedShift,
    ) -> NotImplementedType | Stream[U, E | F, R | S]:
        if not callable(step) and not isinstance(
            step, (Stream, Effect, Ok, Err)
        ):
            return NotImplemented
        if _wrapped_step(step):
            return self >> step.call
        following = _constant(step)

        def followed(
            item: Effect[T, E],
        ) -> Effect[_Joining[U, F] | U, E | F, S]:
            return item >> following >> _joining

        return Stream(_each(self._subscription, followed))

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
        handling = _handling(handle)

        def recovered(
            item: Effect[T, E],
        ) -> Effect[T | _Joining[U, F] | U, F, S]:
            return item | handling

        return Stream(_each(self._subscription, recovered))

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
        return Stream(_each(self._subscription, Effect[T, E].merged))

    def failing_as[F](self, convert: Callable[[E], F]) -> Stream[T, F, R]:
        def converted(item: Effect[T, E]) -> Effect[T, F]:
            return item.failing_as(convert)

        return Stream(_each(self._subscription, converted))

    def on_success[F = Never, S = Never](
        self, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        def observed(item: Effect[T, E]) -> Effect[T, E | F, S]:
            return item.on_success(step)

        return Stream(_each(self._subscription, observed))

    def on_failure[F = Never, S = Never](
        self, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        def observed(item: Effect[T, E]) -> Effect[T, E | F, S]:
            return item.on_failure(step)

        return Stream(_each(self._subscription, observed))

    def limited(self, *, seconds: float) -> Stream[T, E | TimedOut, R]:
        return Stream(
            partial(_limited_stream, self._subscription, seconds=seconds)
        )

    def ensuring[S = Never](
        self, cleanup: Effect[object, Never, S]
    ) -> Stream[T, E, R | S]:
        def ensured(
            work: Effect[None, E, object],
        ) -> Effect[None, E, object]:
            return work.ensuring(cleanup)

        return Stream(partial(_around, self._subscription, around=ensured))

    def traced(
        self,
        name: str,
        /,
        *,
        attributes: Mapping[str, Attribute] = no_attributes,
    ) -> Stream[T, E, R | Tracer]:
        def traced_work(
            work: Effect[None, E, object],
        ) -> Effect[None, E, object]:
            return work.traced(name, attributes=attributes)

        return Stream(partial(_around, self._subscription, around=traced_work))

    def _filtered[U, F](
        self,
        transform: Callable[
            [AsyncIterator[Result[T, E]]], AsyncGenerator[Result[U, F]]
        ],
        /,
    ) -> Stream[U, F, R]:
        return Stream(
            partial(_filtered, self._subscription, transform=transform)
        )

    def taken(self, count: int, /) -> Stream[T, E, R]:
        return self._filtered(partial(_up_to, count=count))

    def kept(self, keeps: Callable[[T], bool], /) -> Stream[T, E, R]:
        return self._filtered(partial(_kept, keeps=keeps))

    def chunked(self, size: int, /) -> Stream[FrozenList[T], E, R]:
        return self._filtered(partial(_chunked, size=size))

    def until(self, stops: Callable[[T], bool], /) -> Stream[T, E, R]:
        return self._filtered(partial(_until, stops=stops))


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
        kind, handling = self._kind, _handling(handle)

        def recovered(
            item: Effect[T, X | Rest],
        ) -> Effect[T | _Joining[U, F] | U, Rest | F, S]:
            return item.on(kind) | handling

        return Stream(_each(self._found, recovered))


@final
class _Joining[T, E]:
    __slots__: Sequence[str] = ("stream",)
    stream: Final[Stream[T, E, object]]

    def __init__(self, stream: Stream[T, E, object], /) -> None:
        self.stream = stream


@final
@record
class _Ended: ...


_ended: Final = _Ended()


async def _read_from[T, E](
    reads: _Reads[T, E, object],
) -> AsyncGenerator[Result[T, E]]:
    for work in reads():
        yield await work


def _each[A, X, U, F](
    subscription: Subscription[A, X], each: _Each[A, X, U, F], /
) -> Subscription[U, F]:
    return partial(_bound, subscription, each=each)


def _reading[T, E](reads: _Reads[T, E, object]) -> Subscription[T, E]:
    return partial(_source, partial(_read_from, reads))


def _constant[A, U, F, S](
    step: _Step[A, U, F, S],
) -> Callable[[A], _Operand[U, F, S] | U]:
    if callable(step):
        return step

    def constant(_: A) -> _Operand[U, F, S]:
        return step

    return constant


def _joining[U, F](found: Stream[U, F, object] | U) -> _Joining[U, F] | U:
    return _Joining(found) if _is_stream(found) else found


def _handling[X, U, F, S](
    handle: _Step[X, U, F, S],
) -> Callable[[X], Effect[_Joining[U, F] | U, F, S]]:
    handling = _constant(handle)

    def recovered(error: X) -> Effect[_Joining[U, F] | U, F, S]:
        return (settled(Err(error)) | handling) >> _joining

    return recovered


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
        case Effect():
            return Stream(_reading(partial(iter, (found,))))
        case Ok() | Err():
            return Stream(_reading(partial(iter, (settled(found),))))
        case _:
            return Stream(_reading(partial(_settled_inputs, found)))


type _Items[T] = (
    tuple[T, ...]
    | list[T]
    | set[T]
    | frozenset[T]
    | Mapping[T, object]
    | OrderedCollection[T]
)
type _Scalar = (
    str
    | bytes
    | PathLike[str]
    | PathLike[bytes]
    | int
    | float
    | complex
    | DataclassInstance
    | None
)


def _collection[A](source: A | Collection[A]) -> TypeIs[Collection[A]]:
    return isinstance(source, Collection)


def _single_input[A](source: A | Collection[A]) -> TypeGuard[A]:
    return isinstance(source, (str, bytes, PathLike))


def _raw_input[A](source: A | Collection[A]) -> Stream[A] | Effect[A]:
    if _single_input(source):
        return settled(Ok(source))
    if _collection(source):
        return streamed(source)
    return settled(Ok(source))


@final
class _Pipe:
    @overload
    def __rrshift__[T, E, R](
        self, source: Stream[T, E, R], /
    ) -> Stream[T, E, R]: ...

    @overload
    def __rrshift__[T, E, R](
        self, source: Effect[T, E, R], /
    ) -> Effect[T, E, R]: ...

    @overload
    def __rrshift__[T, E](self, source: Result[T, E], /) -> Effect[T, E]: ...

    @overload
    def __rrshift__[T: _Scalar](self, source: T, /) -> Effect[T]: ...

    @overload
    def __rrshift__[T](self, source: _Items[T], /) -> Stream[T]: ...

    @overload
    def __rrshift__(self, source: range, /) -> Stream[int]: ...

    def __rrshift__(
        self, source: object, /
    ) -> Stream[object, object, object] | Effect[object, object, object]:
        match source:
            case Stream() | Effect():
                return source
            case Ok() | Err():
                return settled(source)
            case _:
                return _raw_input(source)


pipe: Final = _Pipe()


@final
class _PipelineStep[A, B]:
    __slots__: Sequence[str] = ("_call",)

    def __init__(self, call: Callable[[A], B], /) -> None:
        self._call: Final = call

    @property
    def call(self) -> Callable[[A], B]:
        return self._call

    def __call__(self, value: A, /) -> B:
        return self.call(value)

    @overload
    def __rshift__[V, T, U, E, R, F, S](
        self: _PipelineStep[V, Effect[T, E, R]],
        following: Callable[[T], Effect[U, F, S]],
        /,
    ) -> _PipelineStep[V, Effect[U, E | F, R | S]]: ...

    @overload
    def __rshift__[V, T, U, E, R, F = Never](
        self: _PipelineStep[V, Effect[T, E, R]],
        following: Callable[[T], Result[U, F] | U],
        /,
    ) -> _PipelineStep[V, Effect[U, E | F, R]]: ...

    @overload
    def __rshift__[V, T, U, F, S, E = Never](
        self: _PipelineStep[V, Result[T, E] | T],
        following: Callable[[T], Effect[U, F, S]],
        /,
    ) -> _PipelineStep[V, Effect[U, E | F, S]]: ...

    @overload
    def __rshift__[V, T, U, E, F = Never](
        self: _PipelineStep[V, Result[T, E]],
        following: Callable[[T], Result[U, F] | U],
        /,
    ) -> _PipelineStep[V, Effect[U, E | F]]: ...

    @overload
    def __rshift__[V, T, U, F](
        self: _PipelineStep[V, T],
        following: Callable[[T], Result[U, F]],
        /,
    ) -> _PipelineStep[V, Effect[U, F]]: ...

    @overload
    def __rshift__[V, T, U](
        self: _PipelineStep[V, T],
        following: Callable[[T], U],
        /,
    ) -> _PipelineStep[V, Effect[U]]: ...

    def __rshift__[V, T, U, E, R, F, S](
        self: _PipelineStep[V, Effect[T, E, R] | Result[T, E] | T],
        following: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
        | ReflectedShift,
        /,
    ) -> _PipelineStep[V, Effect[U, E | F, R | S]] | NotImplementedType:
        if not callable(following):
            return NotImplemented
        next_step = following.call if _wrapped_step(following) else following

        def composed(value: V, /) -> Effect[U, E | F, R | S]:
            return settled(Ok(value)) >> self.call >> next_step

        return _PipelineStep(composed)

    @overload
    def __rrshift__[V, T, E = Never, R = Never](
        self: _PipelineStep[V, _Operand[T, E, R] | T], source: _Items[V], /
    ) -> Stream[T, E, R]: ...

    @overload
    def __rrshift__[T, E = Never, R = Never](
        self: _PipelineStep[int, _Operand[T, E, R] | T], source: range, /
    ) -> Stream[T, E, R]: ...

    @overload
    def __rrshift__[V: _Scalar, T, E = Never, R = Never](
        self: _PipelineStep[V, Effect[T, E, R] | Result[T, E] | T],
        source: V,
        /,
    ) -> Effect[T, E, R]: ...

    def __rrshift__[V](
        self: _PipelineStep[V, object], source: V | Collection[V], /
    ) -> object:
        return _raw_input(source) >> self


def _wrapped_step[A, T, E, R](
    step: _Step[A, T, E, R],
) -> TypeIs[_PipelineStep[A, _Operand[T, E, R] | T]]:
    return isinstance(step, _PipelineStep)


type PipelineStep[A, B] = _PipelineStep[A, B]


step: Final = _PipelineStep


def stream[**P, T, E](
    work: Callable[P, AsyncGenerator[Result[T, E]]],
) -> Callable[P, Stream[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Stream[T, E]:
        return Stream(partial(_source, partial(work, *args, **kwargs)))

    return made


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
        yield await sleep(0, item)
        if isinstance(item, Err):
            return


def _is_stream[T, E](
    found: Stream[T, E, object] | T,
) -> TypeIs[Stream[T, E, object]]:
    return isinstance(found, Stream)


def _is_joining[T, E](
    found: _Joining[T, E] | T,
) -> TypeIs[_Joining[T, E]]:
    return isinstance(found, _Joining)


async def _bound_items[A, X, U, F](
    items: AsyncIterator[Result[A, X]],
    *,
    each: _Each[A, X, U, F],
    inner: AsyncExitStack[bool | None],
) -> AsyncGenerator[Result[U, F]]:
    async for item in items:
        following = await each(settled(item))
        async for result in _resolved(following, inner=inner):
            yield result
            if isinstance(result, Err):
                return


async def _resolved[T, E](
    found: Result[_Joining[T, E] | T, E],
    *,
    inner: AsyncExitStack[bool | None],
) -> AsyncGenerator[Result[T, E]]:
    match found:
        case Ok(value):
            if _is_joining(value):
                opened = await inner.enter_async_context(
                    value.stream.subscribed()
                )
                async for item in opened:
                    yield item
                await inner.aclose()
            else:
                yield Ok(value)
        case failure:
            yield Err(failure.error)


@asynccontextmanager
async def _bound[A, X, U, F](
    subscription: Subscription[A, X],
    *,
    each: _Each[A, X, U, F],
) -> AsyncGenerator[AsyncIterator[Result[U, F]]]:
    async with subscription() as items, AsyncExitStack() as inner:
        following = _bound_items(items, each=each, inner=inner)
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
            if (
                isinstance(result, Err)
                and not started.is_set()
                and await anext(requests, _ended) is not _ended
            ):
                await supply.send(Err(result.error))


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
    subscription: Subscription[T, E], *, around: _Around[E] | None = None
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
def provided_stream[I, T, S](
    provider: Provides[I, Never, S], found: Stream[T, Never, I], /
) -> Stream[T, Never, S]: ...


@overload
def provided_stream[I, T, E, F, S](
    provider: Provides[I, F, S], found: Stream[T, E, I], /
) -> Stream[T, E | F, S]: ...


@overload
def provided_stream[I, T, S, Rest = Never](
    provider: Provides[I, Never, S], found: Stream[T, Never, I | Rest], /
) -> Stream[T, Never, S | Rest]: ...


@overload
def provided_stream[I, T, E = Never, F = Never, S = Never, Rest = Never](
    provider: Provides[I, F, S], found: Stream[T, E, I | Rest], /
) -> Stream[T, E | F, S | Rest]: ...


def provided_stream[I, T, E, F, S, Rest](
    provider: Provides[I, F, S], found: Stream[T, E, I | Rest], /
) -> Stream[T, E | F, S | Rest]:
    return Stream(partial(_around, found.subscribed, around=provider.provide))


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


def _blocks(
    file: TextIOWrapper, *, block_size: int
) -> Stream[Sequence[str], OSError]:
    read = threaded(partial(file.readlines, block_size), catching=OSError)

    def reads() -> Iterator[Effect[Sequence[str], OSError]]:
        return repeat(read)

    return Stream(_reading(reads)).until(not_)


def _unterminated(block: Sequence[str]) -> Stream[str]:
    return streamed(FrozenList(line.removesuffix("\n") for line in block))


def file_lines(
    path: str | PathLike[str], /, *, block_size: int = _block_size
) -> Stream[str, OSError]:
    opened = entered(partial(open, path, encoding="utf-8"), catching=OSError)
    blocks = streamed(opened) >> partial(_blocks, block_size=block_size)
    return scoped(blocks) >> _unterminated
