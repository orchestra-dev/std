from asyncio import Queue, get_running_loop, sleep, timeout_at, wait
from contextlib import AsyncExitStack, aclosing
from functools import partial, wraps
from operator import not_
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
import std.result
from std._placement import placed_call
from std._reads import take_read_lane
from std._scope import StartGate, no_attributes, passed, start_gate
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
    catching,
    collected,
    entered,
    settled,
    started_in_scope,
    threaded,
)
from std.record import record, stateful
from std.result import Err, Ok, Result

type _Operand[T, E, R] = Stream[T, E, R] | Effect[T, E, R] | Result[T, E]
type _Step[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Around = Callable[
    [Effect[None, object, object]], Effect[object, object, object]
]

_block_size: Final = 1 << 16


@final
class Stream[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_read_ahead", "pulled")
    pulled: Final[Callable[[], AsyncGenerator[Result[T, E]]]]

    def __init__(
        self,
        pulled: Callable[[], AsyncGenerator[Result[T, E]]],
        /,
        *,
        _read_ahead: bool = False,
    ) -> None:
        self.pulled = pulled
        self._read_ahead: Final = _read_ahead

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
        if self._read_ahead and _independent(step):
            return Stream(
                partial(_read_items, self, step=step), _read_ahead=True
            )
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

    def interleave_with[U, F = Never, S = Never](
        self, other: _Operand[U, F, S]
    ) -> Stream[T | U, E | F, R | S]:
        return Stream(
            partial(
                _each_at_once,
                streamed((self, streamed(other))),
                step=streamed,
                staffing=_Staffing(at_once=2, ordered=False, ahead=2, spaced=0),
            )
        )

    def __add__[U, F = Never, S = Never](
        self, then: _Operand[U, F, S]
    ) -> Stream[T | U, E | F, R | S]:
        parts = FrozenList[Stream[T | U, E | F, R | S]]((self, streamed(then)))
        return Stream(
            partial(_bound, streamed(parts), success=streamed, failure=_failed)
        )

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

    @overload
    def each[U, F = Never, S = Never](
        self,
        step: Callable[[T], Stream[U, F, S]] | Stream[U, F, S],
        /,
        *,
        at_once: int,
        ordered: bool = True,
        ahead: int | None = None,
        spaced: float = 0,
    ) -> Stream[U, E | F, R | S]: ...

    @overload
    def each[U, F = Never, S = Never](
        self,
        step: Callable[[T], _Operand[U, F, S] | U] | _Operand[U, F, S],
        /,
        *,
        at_once: int,
        ordered: bool = True,
        ahead: int | None = None,
        spaced: float = 0,
    ) -> Stream[U, E | F, R | S]: ...

    def each[U, F, S](
        self,
        step: Callable[[T], _Operand[U, F, S] | U] | _Operand[U, F, S],
        /,
        *,
        at_once: int,
        ordered: bool = True,
        ahead: int | None = None,
        spaced: float = 0,
    ) -> Stream[U, E | F, R | S]:
        if at_once < 1:
            raise ValueError(at_once)
        if ahead is not None and ahead < 1:
            raise ValueError(ahead)
        return Stream(
            partial(
                _each_at_once,
                self,
                step=partial(_following, step=step),
                staffing=_Staffing(
                    at_once=at_once,
                    ordered=ordered,
                    ahead=ahead if ahead is not None else at_once,
                    spaced=spaced,
                ),
            )
        )

    def collected(self) -> Effect[FrozenList[T], E, R]:
        return std.effect.scoped(Effect(partial(_collected, self)))

    def folded[A](
        self, start: A, /, *, step: Callable[[A, T], A]
    ) -> Effect[A, E, R]:
        return std.effect.scoped(
            Effect(partial(_folded, self, start=start, step=step))
        )

    def drained(self) -> Effect[None, E, R]:
        return std.effect.scoped(Effect(partial(_drained, self)))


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


async def _read_one[A, T, X, E, R](
    item: Result[A, X], *, step: IndependentRead[A, T, E, R]
) -> Result[T, X | E]:
    if isinstance(item, Err):
        return Err(item.error)
    return await step(item.value)


async def _read_items[A, X, U, F, S](
    source: Stream[A, X, object], *, step: IndependentRead[A, U, F, S]
) -> AsyncGenerator[Result[U, X | F]]:
    lane = take_read_lane()
    if lane is None:
        sequential = _pulled(source)
        try:
            async for item in sequential:
                yield await _read_one(item, step=step)
        finally:
            await sequential.aclose()
        return
    overlapping = _overlapping_reads(source, step=step)
    try:
        async for item in overlapping:
            yield item
    finally:
        try:
            await overlapping.aclose()
        finally:
            lane.clear()


async def _overlapping_reads[A, X, U, F, S](
    source: Stream[A, X, object], *, step: IndependentRead[A, U, F, S]
) -> AsyncGenerator[Result[U, X | F]]:
    items = _pulled(source)
    reads: Queue[ScopedTask[U, X | F]] = _read_window()
    try:
        async for item in items:
            reads.put_nowait(
                started_in_scope(Effect(partial(_read_one, item, step=step)))
            )
            if reads.full():
                yield _read_result(await reads.get_nowait())
        while not reads.empty():
            yield _read_result(await reads.get_nowait())
    finally:
        try:
            await _finish_reads(reads)
        finally:
            await items.aclose()


def _read_window[T, E]() -> Queue[ScopedTask[T, E]]:
    return Queue(maxsize=2)


def _read_result[T, E](
    finished: Result[Result[T, E], Exception],
) -> Result[T, E]:
    if isinstance(finished, Err):
        raise finished.error
    return finished.value


async def _finish_reads[T, E](reads: Queue[ScopedTask[T, E]]) -> None:
    while not reads.empty():
        pending = reads.get_nowait()
        _ = pending.cancel()
        _ = await wait((pending,))
        if not pending.cancelled():
            _ = _read_result(pending.result())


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
                _read_ahead=isinstance(found, FrozenList | range)
                or type(found) is tuple,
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
@record
class _Raised:
    error: Exception


@final
@record
class _Done: ...


_done: Final = _Done()

type _Lane[U, F] = Queue[Result[U, F] | _Raised | _Done | _Ended]


@final
@stateful
class _Job[A, U, F]:
    value: A
    into: _Lane[U, F]


async def _opened_in_order[U, F](
    *, order: Queue[_Lane[U, F] | _Ended]
) -> _Lane[U, F]:
    lane: _Lane[U, F] = Queue()
    await order.put(lane)
    return lane


async def _shared[U, F](lane: _Lane[U, F]) -> _Lane[U, F]:
    return await sleep(0, lane)


async def _assigned[A, U, X](
    item: Result[A, X],
    *,
    work: Queue[_Job[A, U, X] | _Ended],
    opened: Callable[[], Awaitable[_Lane[U, X]]],
) -> None:
    match item:
        case Ok(value):
            await work.put(_Job(value=value, into=await opened()))
        case _:
            lane = await opened()
            await lane.put(Err(item.error))
            await lane.put(_done)


@catching(Exception)
async def _assigned_each[A, U, X](
    found: Stream[A, X, object],
    *,
    work: Queue[_Job[A, U, X] | _Ended],
    opened: Callable[[], Awaitable[_Lane[U, X]]],
) -> None:
    async with aclosing(_pulled(found)) as pulled:
        async for item in pulled:
            await _assigned(item, work=work, opened=opened)


async def _fed[A, U, X](
    found: Stream[A, X, object],
    *,
    work: Queue[_Job[A, U, X] | _Ended],
    opened: Callable[[], Awaitable[_Lane[U, X]]],
    workers: int,
) -> Result[None, Never]:
    if isinstance(
        fed := await _assigned_each(found, work=work, opened=opened), Err
    ):
        await (await opened()).put(_Raised(error=fed.error))
    for _ in range(workers):
        await work.put(_ended)
    return Ok(None)


@catching(Exception)
async def _ran_job[A, U, F](
    job: _Job[A, U, F], *, step: Callable[[A], Stream[U, F, object]]
) -> None:
    async with aclosing(_pulled(step(job.value))) as following:
        async for item in following:
            await job.into.put(item)


def _reported(ran: Result[None, Exception]) -> _Raised | _Done:
    match ran:
        case Err(error):
            return _Raised(error=error)
        case _:
            return _done


async def _worked[A, U, F](
    step: Callable[[A], Stream[U, F, object]],
    *,
    work: Queue[_Job[A, U, F] | _Ended],
    gate: StartGate,
) -> Result[None, Never]:
    while isinstance(job := await work.get(), _Job):
        await passed(gate)
        ran = await _ran_job(job, step=step)
        await job.into.put(_reported(ran))
    return Ok(None)


async def _closed_after[U, F](
    forks: Iterable[Fork[None, Never]], *, order: Queue[_Lane[U, F] | _Ended]
) -> Result[None, Never]:
    _ = await collected(fork.joined() for fork in forks)
    await order.put(_ended)
    return Ok(None)


async def _sequenced[U, F](
    order: Queue[_Lane[U, F] | _Ended], *, into: _Lane[U, F]
) -> Result[None, Never]:
    while not isinstance(lane := await order.get(), _Ended):
        while not isinstance(arrival := await lane.get(), _Done):
            await into.put(arrival)
    await into.put(_ended)
    return Ok(None)


@final
@stateful
class _Lanes[A, U, F]:
    outputs: _Lane[U, F]
    order: Queue[_Lane[U, F] | _Ended]
    work: Queue[_Job[A, U, F] | _Ended]
    gate: StartGate


@final
@record
class _Staffing:
    at_once: int
    ordered: bool
    ahead: int
    spaced: float


async def _staffed[A, X, U, F](
    found: Stream[A, X, object],
    *,
    step: Callable[[A], Stream[U, F, object]],
    at_once: int,
    lanes: _Lanes[A, U, X | F],
    opened: Callable[[], Awaitable[_Lane[U, X | F]]],
) -> FrozenList[Fork[None, Never]]:
    feeding = FrozenList((
        await _started(
            Effect(
                partial(
                    _fed, found, work=lanes.work, opened=opened, workers=at_once
                )
            )
        ),
        *[
            await _started(
                Effect(partial(_worked, step, work=lanes.work, gate=lanes.gate))
            )
            for _ in range(at_once)
        ],
    ))
    return FrozenList((
        *feeding,
        await _started(
            Effect(partial(_closed_after, feeding, order=lanes.order))
        ),
        await _started(
            Effect(partial(_sequenced, lanes.order, into=lanes.outputs))
        ),
    ))


def _delivered[U, F](
    arrival: Result[U, F] | _Raised | _Done,
) -> Iterator[Result[U, F]]:
    match arrival:
        case _Raised(error=error):
            raise error
        case _Done():
            return
        case _:
            yield arrival


async def _interrupted(forks: Iterable[Fork[None, Never]]) -> None:
    for fork in forks:
        _ = await fork.interrupted()


async def _each_at_once[A, X, U, F](
    found: Stream[A, X, object],
    *,
    step: Callable[[A], Stream[U, F, object]],
    staffing: _Staffing,
) -> AsyncGenerator[Result[U, X | F]]:
    lanes = _Lanes[A, U, X | F](
        outputs=Queue(maxsize=1),
        order=Queue(maxsize=staffing.ahead),
        work=Queue(maxsize=1),
        gate=start_gate(staffing.spaced),
    )
    forks = await _staffed(
        found,
        step=step,
        at_once=staffing.at_once,
        lanes=lanes,
        opened=partial(_opened_in_order, order=lanes.order)
        if staffing.ordered
        else partial(_shared, lanes.outputs),
    )
    try:
        while not isinstance(arrival := await lanes.outputs.get(), _Ended):
            for item in _delivered(arrival):
                yield item
    finally:
        await _interrupted(forks)


async def _collected[T, E](
    found: Stream[T, E, object],
) -> Result[FrozenList[T], E]:
    async with aclosing(_pulled(found)) as pulled:
        return std.result.collected([item async for item in pulled])


async def _folded[A, T, E](
    found: Stream[T, E, object], *, start: A, step: Callable[[A, T], A]
) -> Result[A, E]:
    held: Queue[Result[A, E]] = _handoff()
    held.put_nowait(Ok(start))
    async with aclosing(_pulled(found)) as pulled:
        async for item in pulled:
            held.put_nowait(_stepped(held.get_nowait(), item=item, step=step))
    return held.get_nowait()


def _stepped[A, T, E](
    folded: Result[A, E], *, item: Result[T, E], step: Callable[[A, T], A]
) -> Result[A, E]:
    match folded, item:
        case Ok(total), Ok(value):
            return Ok(step(total, value))
        case Ok(), Err(error):
            return Err(error)
        case _:
            return folded


def _nothing(_: object) -> None:
    return None


async def _drained[E](found: Stream[object, E, object]) -> Result[None, E]:
    async with aclosing(_pulled(found)) as pulled:
        failures = [item async for item in pulled if isinstance(item, Err)]
    return std.result.collected(failures) >> _nothing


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
