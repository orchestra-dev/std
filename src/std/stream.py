from asyncio import (
    Event,
    Future,
    Queue,
    get_running_loop,
    sleep,
    timeout_at,
    wait,
)
from contextlib import AsyncExitStack, aclosing
from functools import partial, wraps
from operator import not_
from types import NotImplementedType
from typing import Final, Never, TypeIs, final, overload
lazy from collections.abc import (
    AsyncGenerator,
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

import std.effect
from std._consume import FindWhere, NoMatch, Reflected, matching, materialized
from std._placement import placed_call
from std._reads import take_read_lane
from std._scope import first_crash, no_attributes
from std.collections import FrozenList, FrozenOrderedDict, OrderedMapping
from std.effect import (
    Attribute,
    Effect,
    Fork,
    IndependentRead,
    Scope,
    ScopedTask,
    TimedOut,
    Tracer,
    entered,
    settled,
    started_in_scope,
    threaded,
)
from std.record import record, stateful
from std.result import Err, Ok, Result, raised

type _Operand[T, E, R] = Stream[T, E, R] | Effect[T, E, R] | Result[T, E]
type _Step[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Around = Callable[
    [Effect[None, object, object]], Effect[object, object, object]
]

type _Reads[T, E, R] = Callable[[], Iterator[Effect[T, E, R]]]

_block_size: Final = 1 << 16


@final
class Stream[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_reads", "pulled")
    pulled: Final[Callable[[], AsyncGenerator[Result[T, E]]]]

    def __init__(
        self,
        pulled: Callable[[], AsyncGenerator[Result[T, E]]],
        /,
        *,
        _reads: _Reads[T, E, R] | None = None,
    ) -> None:
        self.pulled = pulled
        self._reads: Final = _reads

    @overload
    def __xor__(self, finish: FindWhere[T], /) -> Effect[T, E | NoMatch, R]: ...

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

    def __xor__(
        self,
        finish: Callable[[FrozenList[T]], object] | FindWhere[T] | Reflected,
        /,
    ) -> NotImplementedType | Effect[object, object, object]:
        if isinstance(finish, FindWhere):
            return std.effect.scoped(
                Effect(partial(matching, self.pulled, accepts=finish.accepts))
            )
        if not callable(finish):
            return NotImplemented
        return std.effect.scoped(
            Effect(partial(materialized, self.pulled)) >> finish
        )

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
                self,
                success=partial(_following, step=step),
                failure=_failed,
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
                self,
                success=_passed,
                failure=partial(_following, step=handle),
            )
        )

    def __and__[U, F = Never, S = Never](
        self, other: _Operand[U, F, S]
    ) -> Stream[tuple[T, U], E | F, R | S]:
        return Stream(partial(_zipped, self, other=streamed(other)))

    def __add__[U, F = Never, S = Never](
        self, other: _Operand[U, F, S]
    ) -> Stream[T | U, E | F, R | S]:
        return Stream(partial(_union, self, other=streamed(other)))

    def on[X](self, kind: type[X]) -> _On[T, E, R, X]:
        return _On(self, kind=kind)

    def merged(self) -> Stream[T | E, Never, R]:
        return Stream(partial(_bound, self, success=_passed, failure=_passed))

    def failing_as[F](self, convert: Callable[[E], F]) -> Stream[T, F, R]:
        return Stream(
            partial(
                _bound,
                self,
                success=_passed,
                failure=partial(_converted, convert=convert),
            )
        )

    def on_success[F = Never, S = Never](
        self, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        return Stream(
            partial(
                _bound,
                self,
                success=partial(_succeeded, step=step),
                failure=_failed,
            )
        )

    def on_failure[F = Never, S = Never](
        self, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
    ) -> Stream[T, E | F, R | S]:
        return Stream(
            partial(
                _bound,
                self,
                success=_passed,
                failure=partial(_failed_after, step=step),
            )
        )

    def limited(self, *, seconds: float) -> Stream[T, E | TimedOut, R]:
        return Stream(partial(_limited, self, seconds=seconds))

    def ensuring[S = Never](
        self, cleanup: Effect[object, Never, S]
    ) -> Stream[T, E, R | S]:
        return Stream(partial(_ensured, self, cleanup=cleanup))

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
                self,
                around=partial(
                    _traced,
                    name=name,
                    attributes=FrozenOrderedDict.of(attributes),
                ),
            )
        )

    def taken(self, count: int, /) -> Stream[T, E, R]:
        return Stream(partial(_taken, self, count=count))

    def kept(self, keeps: Callable[[T], bool], /) -> Stream[T, E, R]:
        return Stream(partial(_kept, self, keeps=keeps))

    def chunked(self, size: int, /) -> Stream[FrozenList[T], E, R]:
        return Stream(partial(_chunked, self, size=size))

    def until(self, stops: Callable[[T], bool], /) -> Stream[T, E, R]:
        return Stream(partial(_until, self, stops=stops))


@final
class _On[T, E, R, X]:
    __slots__: Sequence[str] = ("_found", "_kind")

    def __init__(self, found: Stream[T, E, R], /, *, kind: type[X]) -> None:
        self._found: Final[Stream[T, E, R]] = found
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
                success=_passed,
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


async def _read_items[T, E](
    reads: _Reads[T, E, object],
) -> AsyncGenerator[Result[T, E]]:
    source = Stream(partial(_read_from, reads()))
    lane = take_read_lane()
    pulled = _pulled(source + source if lane is not None else source)
    try:
        async for item in pulled:
            yield item
    finally:
        try:
            await pulled.aclose()
        finally:
            if lane is not None:
                lane.clear()


def _given_operand[A, U, F, S](
    step: _Step[A, U, F, S],
) -> TypeIs[_Operand[U, F, S]]:
    return isinstance(step, Stream | Effect | Ok | Err)


def _returned_operand[U, F, S](
    found: _Operand[U, F, S] | U,
) -> TypeIs[_Operand[U, F, S]]:
    return isinstance(found, Stream | Effect | Ok | Err)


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
            return Stream(partial(_once, found))
        case _:
            return Stream(
                partial(_values, found),
                _reads=partial(_settled_inputs, found)
                if type(found) in {FrozenList, range, tuple}
                else None,
            )


def stream[**P, T, E](
    work: Callable[P, AsyncGenerator[Result[T, E]]],
) -> Callable[P, Stream[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Stream[T, E]:
        return Stream(partial(work, *args, **kwargs))

    return made


def _streaming[U, F, S](found: _Operand[U, F, S] | U) -> Stream[U, F, S]:
    if _returned_operand(found):
        return streamed(found)
    return streamed(Ok(found))


def _following[A, U, F, S](
    given: A, *, step: _Step[A, U, F, S]
) -> Stream[U, F, S]:
    if _given_operand(step):
        return streamed(step)
    placed = placed_call(given, step=step)
    if placed is None:
        return _streaming(step(given))
    return Stream(partial(_placed_items, placed))


async def _placed_items[U, F, S](
    placed: Awaitable[_Operand[U, F, S] | U],
) -> AsyncGenerator[Result[U, F]]:
    items = _pulled(_streaming(await placed))
    try:
        async for item in items:
            yield item
    finally:
        await items.aclose()


def _passed[T](value: T) -> Stream[T]:
    return streamed(Ok(value))


def _failed[E](error: E) -> Stream[Never, E]:
    return streamed(Err(error))


def _converted[E, F](
    error: E, *, convert: Callable[[E], F]
) -> Stream[Never, F]:
    return _failed(convert(error))


def _succeeded[T, F, S](
    value: T, *, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
) -> Stream[T, F, S]:
    return streamed(settled(Ok(value)).on_success(step))


def _failed_after[E, F, S](
    error: E, *, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
) -> Stream[Never, E | F, S]:
    return streamed(settled(Err(error)).on_failure(step))


def _caught[X, U, F, Rest](
    error: X | Rest, *, kind: type[X], handle: _Step[X, U, F, object]
) -> Stream[U, F | Rest, object]:
    match Err(error).on(kind) | partial(_following, step=handle):
        case Ok(following):
            return following
        case uncaught:
            return _failed(uncaught.error)


def _continued[A, X, U, F](
    item: Result[A, X],
    *,
    success: Callable[[A], Stream[U, F, object]],
    failure: Callable[[X], Stream[U, F, object]],
) -> Stream[U, F, object]:
    match item:
        case Ok(value):
            return success(value)
        case _:
            return failure(item.error)


async def _through_failure[T, E](
    pulled: AsyncGenerator[Result[T, E]],
) -> AsyncGenerator[Result[T, E]]:
    try:
        async for item in pulled:
            yield item
            if isinstance(item, Err):
                return
    finally:
        await pulled.aclose()


def _handoff[T]() -> Queue[T]:
    return Queue(maxsize=1)


def _pulled[T, E](found: Stream[T, E, object]) -> AsyncGenerator[Result[T, E]]:
    return _through_failure(found.pulled())


async def _bound[A, X, U, F](
    found: Stream[A, X, object],
    *,
    success: Callable[[A], Stream[U, F, object]],
    failure: Callable[[X], Stream[U, F, object]],
) -> AsyncGenerator[Result[U, F]]:
    pulled = _pulled(found)
    try:
        async for item in pulled:
            following = _pulled(
                _continued(item, success=success, failure=failure)
            )
            try:
                async for each in following:
                    yield each
            finally:
                await following.aclose()
    finally:
        await pulled.aclose()


async def _until[T, E](
    found: Stream[T, E, object], *, stops: Callable[[T], bool]
) -> AsyncGenerator[Result[T, E]]:
    pulled = _pulled(found)
    try:
        async for item in pulled:
            yield item
            if isinstance(item, Ok) and stops(item.value):
                return
    finally:
        await pulled.aclose()


async def _kept[T, E](
    found: Stream[T, E, object], *, keeps: Callable[[T], bool]
) -> AsyncGenerator[Result[T, E]]:
    pulled = _pulled(found)
    try:
        async for item in pulled:
            if isinstance(item, Ok) and not keeps(item.value):
                continue
            yield item
    finally:
        await pulled.aclose()


async def _taken[T, E](
    found: Stream[T, E, object], *, count: int
) -> AsyncGenerator[Result[T, E]]:
    pulled = _pulled(found)
    try:
        for _ in range(count):
            if isinstance(item := await anext(pulled, _ended), _Ended):
                return
            yield item
    finally:
        await pulled.aclose()


async def _up_to[T, E](
    pulled: AsyncGenerator[Result[T, E]], *, count: int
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


async def _chunked[T, E](
    found: Stream[T, E, object], *, size: int
) -> AsyncGenerator[Result[FrozenList[T], E]]:
    pulled = _pulled(found)
    try:
        while chunk := [item async for item in _up_to(pulled, count=size)]:
            for grouped in _grouped(chunk):
                yield grouped
    finally:
        await pulled.aclose()


def _with[T, U, F](
    value: T, *, other: Result[U, F] | _Ended
) -> Result[tuple[T, U], F] | _Ended:
    match other:
        case Ok(found):
            return Ok((value, found))
        case Err(error):
            return Err(error)
        case _:
            return _ended


async def _paired[T, U, E, F](
    left: AsyncGenerator[Result[T, E]], *, right: AsyncGenerator[Result[U, F]]
) -> Result[tuple[T, U], E | F] | _Ended:
    match await anext(left, _ended):
        case Ok(value):
            return _with(value, other=await anext(right, _ended))
        case Err(error):
            return Err(error)
        case _:
            return _ended


async def _closed(pulls: Iterable[AsyncGenerator[object]]) -> None:
    async with AsyncExitStack() as stack:
        for pulled in pulls:
            _ = stack.push_async_callback(pulled.aclose)


async def _zipped[T, U, E, F](
    found: Stream[T, E, object], *, other: Stream[U, F, object]
) -> AsyncGenerator[Result[tuple[T, U], E | F]]:
    left = _pulled(found)
    right = _pulled(other)
    try:
        while not isinstance(pair := await _paired(left, right=right), _Ended):
            yield pair
    finally:
        await _closed((left, right))


async def _before[T, E](
    pulled: AsyncGenerator[Result[T, E]], *, deadline: float, seconds: float
) -> Result[T, E | TimedOut] | _Ended:
    try:
        async with timeout_at(deadline):
            return await anext(pulled, _ended)
    except TimeoutError:
        return Err(TimedOut(seconds=seconds))


async def _limited[T, E](
    found: Stream[T, E, object], *, seconds: float
) -> AsyncGenerator[Result[T, E | TimedOut]]:
    deadline = get_running_loop().time() + seconds
    pulled = _pulled(found)
    try:
        while not isinstance(
            item := await _before(pulled, deadline=deadline, seconds=seconds),
            _Ended,
        ):
            yield item
    finally:
        await pulled.aclose()


async def _closed_then(
    pulled: AsyncGenerator[object], *, cleanup: Effect[object, Never, object]
) -> None:
    try:
        await pulled.aclose()
    finally:
        _ = await cleanup


async def _ensured[T, E](
    found: Stream[T, E, object], *, cleanup: Effect[object, Never, object]
) -> AsyncGenerator[Result[T, E]]:
    pulled = _pulled(found)
    try:
        async for item in pulled:
            yield item
    finally:
        await _closed_then(pulled, cleanup=cleanup)


def _traced(
    found: Effect[None, object, object],
    *,
    name: str,
    attributes: OrderedMapping[str, Attribute],
) -> Effect[None, object, object]:
    return found.traced(name, attributes=attributes)


async def _started[T, E](found: Effect[T, E, object]) -> Fork[T, E]:
    return (await found.forked()).merged().value


@final
@record
class _Pull: ...


_pull: Final = _Pull()


def _ending_of[E](item: Result[object, E] | _Ended) -> Result[None, E]:
    match item:
        case Err(error):
            return Err(error)
        case _:
            return Ok(None)


async def _supplied[T, E](
    pulled: AsyncGenerator[Result[T, E]],
    *,
    demand: Queue[_Pull | _Ended],
    supply: Queue[Result[T, E] | _Ended],
) -> Result[None, E]:
    while isinstance(await demand.get(), _Pull):
        item = await anext(pulled, _ended)
        await supply.put(item)
        if isinstance(item, Err | _Ended):
            return _ending_of(item)
    return Ok(None)


async def _pumped[T, E](
    found: Stream[T, E, object],
    *,
    demand: Queue[_Pull | _Ended],
    supply: Queue[Result[T, E] | _Ended],
) -> Result[None, E]:
    pulled = _pulled(found)
    try:
        return await _supplied(pulled, demand=demand, supply=supply)
    except Exception:
        supply.put_nowait(_ended)
        raise
    finally:
        await pulled.aclose()


async def _asked[T, E](
    demand: Queue[_Pull | _Ended], *, supply: Queue[Result[T, E] | _Ended]
) -> Result[T, E] | _Ended:
    await demand.put(_pull)
    return await supply.get()


async def _let_go(
    pumping: Fork[object, object],
    *,
    demand: Queue[_Pull | _Ended],
    raised: BaseException | None,
) -> None:
    match raised:
        case None:
            _ = await pumping.joined()
        case GeneratorExit():
            demand.put_nowait(_ended)
            _ = await pumping.joined()
        case _:
            _ = await pumping.interrupted()


async def _around[T, E](
    found: Stream[T, E, object], *, around: _Around
) -> AsyncGenerator[Result[T, E]]:
    demand = Queue[_Pull | _Ended](maxsize=1)
    supply: Queue[Result[T, E] | _Ended] = _handoff()
    pumping = await _started(
        around(Effect(partial(_pumped, found, demand=demand, supply=supply)))
    )
    try:
        while not isinstance(
            item := await _asked(demand, supply=supply), _Ended
        ):
            yield item
    except BaseException as raised:
        await _let_go(pumping, demand=demand, raised=raised)
        raise
    await _let_go(pumping, demand=demand, raised=None)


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
            return Stream(partial(_around, found, around=std.effect.scoped))
        case _:
            return std.effect.scoped(found)


@final
@stateful
class _Offered[T, E]:
    item: Result[T, E]
    consumed: Event


type _Arrival[T, E] = (
    _Offered[T, E] | Future[Result[Result[None, Never], Exception]]
)


async def _offer[T, E](
    source: Stream[T, E, object], *, arrivals: Queue[_Arrival[T, E]]
) -> Result[None, Never]:
    async with aclosing(_pulled(source)) as pulled:
        async for item in pulled:
            consumed = Event()
            arrivals.put_nowait(_Offered(item=item, consumed=consumed))
            _ = await consumed.wait()
    return Ok(None)


def _producer[T, E](
    source: Stream[T, E, object], *, arrivals: Queue[_Arrival[T, E]]
) -> ScopedTask[None, Never]:
    work = Effect(partial(_offer, source, arrivals=arrivals))
    producer = started_in_scope(work)
    producer.add_done_callback(arrivals.put_nowait)
    return producer


async def _stop_producers(producers: Sequence[ScopedTask[None, Never]]) -> None:
    for producer in producers:
        _ = producer.cancel()
    _ = await wait(producers)
    if defects := FrozenList(
        outcome.error
        for task in producers
        if not task.cancelled() and isinstance(outcome := task.result(), Err)
    ):
        raise first_crash(ExceptionGroup("stream producers", defects))


async def _union[T, E](
    source: Stream[T, E, object], *, other: Stream[T, E, object]
) -> AsyncGenerator[Result[T, E]]:
    arrivals = Queue[_Arrival[T, E]]()
    producers = (
        _producer(source, arrivals=arrivals),
        _producer(other, arrivals=arrivals),
    )
    try:
        for _ in producers:
            while isinstance(arrival := await arrivals.get(), _Offered):
                yield arrival.item
                if isinstance(arrival.item, Err):
                    return
                arrival.consumed.set()
            _ = raised(arrival.result())
    finally:
        await _stop_producers(producers)


async def _repeated[T, E](
    found: Effect[T, E, object],
) -> AsyncGenerator[Result[T, E]]:
    while True:
        yield await found


def _blocks(
    file: TextIOWrapper, *, block_size: int
) -> Stream[Sequence[str], OSError]:
    read = threaded(partial(file.readlines, block_size), catching=OSError)
    return Stream(partial(_repeated, read)).until(not_)


def _unterminated(block: Sequence[str]) -> Stream[str]:
    return streamed(FrozenList(line.removesuffix("\n") for line in block))


def file_lines(
    path: str | PathLike[str], /, *, block_size: int = _block_size
) -> Stream[str, OSError]:
    opened = entered(partial(open, path, encoding="utf-8"), catching=OSError)
    blocks = streamed(opened) >> partial(_blocks, block_size=block_size)
    return scoped(blocks) >> _unterminated
