from asyncio import Future, get_running_loop, sleep
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
    closing,
    nullcontext,
)
from dataclasses import is_dataclass
from functools import cache, partial, wraps
from types import (
    BuiltinFunctionType,
    MethodDescriptorType,
    NotImplementedType,
    UnionType,
)
from typing import (
    Concatenate,
    Final,
    Literal,
    Never,
    Protocol,
    TypeAliasType,
    TypeGuard,
    TypeIs,
    cast,
    final,
    get_args,
    get_origin,
    overload,
    override,
    runtime_checkable,
)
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
lazy from os import PathLike

lazy from _typeshed import DataclassInstance
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from std import _batch, _subscription
from std._consume import (
    FindWhere,
    Ordered,
    Reduction,
    Reflected,
    Sharing,
    Subscription,
    Taken,
    Until,
    materialized,
    shared,
)
from std._memo import Memo, composed, remembered
from std._placement import placed_as, step_key
from std._scope import (
    StartGate,
    before_deadline,
    check_cancellation,
    memory_channel,
    no_attributes,
    passed,
    task_group,
)
from std._shapes import (
    declared_result,
    takes_one_input,
    wraps_async_generator,
    wraps_coroutine,
)
from std._steps import (
    Configures,
    Declared,
    Fuses,
    NeedsBody,
    NeedsSettings,
    Ready,
    TakesSettings,
    declared,
    require_body,
    require_callable,
    require_step,
    takes_settings,
)
from std._trips import Observing, Settling
from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    FrozenOrderedSet,
    OrderedCollection,
)
from std.effect import (
    Attribute,
    Clock,
    Effect,
    Steps,
    TimedOut,
    Tracer,
    do,
    settled,
)
from std.record import amend, record, stateful, to
from std.result import Err, Ok, ReflectedShift, Result, outcome
from std.schema import Malformed, to_bytes

type _Plan[T, E, R] = Stream[T, E, R] | Effect[T, E, R]
type _Operand[T, E, R] = _Plan[T, E, R] | Result[T, E]
type _Input[A, E, R] = A | Collection[A] | _Operand[A, E, R]
type _Handler[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Each[A, X, U, F] = Callable[
    [Result[A, X]], Awaitable[Result[_Joining[U, F] | U, F]]
]
type _EachEffect[A, X, U, F] = Callable[
    [Effect[A, X]], Effect[_Joining[U, F] | U, F, object]
]
type _Advance = Callable[
    [Result[object, object]], Awaitable[Result[object, object]]
]

type _Reads[T, E, R] = Callable[[], Iterator[Effect[T, E, R] | Result[T, E]]]


_COLLECTIONS: Final = (FrozenList, FrozenOrderedSet, FrozenOrderedDict)


@final
class _NoOrderError(TypeError):
    @override
    def __str__(self) -> str:
        return (
            "A set has no order, so taken and until would pick arbitrary "
            "items. Put ordered(by=...) before them."
        )


@final
class Stream[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_subscription", "_unordered")
    _subscription: Final[Subscription[T, E]]
    _unordered: Final[bool]

    def __init__(
        self,
        subscription: Subscription[T, E],
        /,
        *,
        unordered: bool = False,
    ) -> None:
        self._subscription = subscription
        self._unordered = unordered

    def _next[U, F, S](
        self,
        subscription: Subscription[U, F],
        /,
    ) -> Stream[U, F, S]:
        return Stream(subscription, unordered=self._unordered)

    def subscribed(
        self,
    ) -> AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]:
        return _subscription.managed(self._subscription)

    @overload
    def __xor__[F](self, finish: FindWhere[T, F], /) -> Effect[T, E | F, R]: ...

    @overload
    def __xor__(
        self,
        finish: Ordered[T] | Taken | Until[T],
        /,
    ) -> Gathering[T, E, R]: ...

    @overload
    def __xor__[Out](
        self,
        finish: Reduction[T, Out],
        /,
    ) -> Effect[Out, E, R]: ...

    @overload
    def __xor__(
        self,
        finish: type[FrozenList[object]],
        /,
    ) -> Effect[FrozenList[T], E, R]: ...

    @overload
    def __xor__(
        self,
        finish: type[FrozenOrderedSet[object]],
        /,
    ) -> Effect[FrozenOrderedSet[T], E, R]: ...

    @overload
    def __xor__[K, V, G, S](
        self: Stream[tuple[K, V], G, S],
        finish: type[FrozenOrderedDict[object, object]],
        /,
    ) -> Effect[FrozenOrderedDict[K, V], G, S]: ...

    def __xor__[F](
        self,
        finish: FindWhere[T, F]
        | Ordered[T]
        | Taken
        | Until[T]
        | Reduction[T, object]
        | type[object]
        | Reflected,
        /,
    ) -> (
        NotImplementedType | Gathering[T, E, R] | Effect[object, object, object]
    ):
        match finish:
            case Ordered():
                return Gathering(source=self) ^ finish
            case Taken() | Until():
                return Gathering(source=self._limited(finish))
            case type() if finish in _COLLECTIONS:
                gathered: Effect[FrozenList[T], E, R] = _subscription.consumed(
                    self._subscription,
                    by=materialized,
                    sharing=Sharing(every=True),
                )
                return gathered >> _closing(finish)
            case Reduction():
                collected: Effect[FrozenList[T], E, R] = _subscription.consumed(
                    self._subscription,
                    by=materialized,
                    sharing=Sharing(every=True),
                )
                return collected >> finish.reduced
            case FindWhere():
                return _subscription.consumed(
                    self._subscription,
                    by=finish.matching,
                    sharing=Sharing(every=False),
                )
            case _:
                return NotImplemented

    def _limited(self, part: Taken | Until[T], /) -> Stream[T, E, R]:
        if self._unordered:
            raise _NoOrderError
        match part:
            case Taken():
                return self._taken(part.count)
            case _:
                return self._until(part.stops)

    @overload
    def __rshift__(self, step: Kept[T]) -> Stream[T, E, R]: ...

    @overload
    def __rshift__[U, H, Q, F = Never, S = Never](
        self,
        step: Pipeline[T, Stream[U, H, Q], F, S, _RequiresRows],
    ) -> Stream[U, E | F | H, R | S | Q]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Pipeline[T, U, F, S, _RequiresRows],
    ) -> Stream[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], Stream[U, F, S]],
    ) -> Stream[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], _Operand[U, F, S] | U],
    ) -> Stream[U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self,
        step: Callable[[T], _Operand[U, F, S] | U] | Kept[T] | ReflectedShift,
    ) -> NotImplementedType | Stream[T, E, R] | Stream[U, E | F, R | S]:
        match step:
            case Kept():
                return self._kept(step.keeps)
            case _:
                require_body(step)
        if not callable(step) or takes_settings(step):
            return NotImplemented

        return self._next(_mapped(self._subscription, step))

    @overload
    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], _Operand[U, F, S]] | _Operand[U, F, S],
    ) -> Stream[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], _Operand[U, F, S] | U] | _Operand[U, F, S],
    ) -> Stream[T | U, F, R | S]: ...

    def __or__[U, F, S](
        self,
        handle: Callable[[E], _Operand[U, F, S] | U] | _Operand[U, F, S],
    ) -> Stream[T | U, F, R | S]:
        handling = _handling(handle)

        def recovered(
            item: Effect[T, E],
        ) -> Effect[T | _Joining[U, F] | U, F, S]:
            return item | handling

        return self._next(_each(self._subscription, recovered, failures=True))

    def __add__[U, F = Never, S = Never](
        self,
        other: _Operand[U, F, S],
    ) -> Stream[T | U, E | F, R | S]:
        first = _alone(self._subscription)
        second = _alone(streamed(other)._subscription)
        return self._next(
            partial(
                _union,
                first,
                other=second,
            )
        )

    def on[X](self, kind: type[X]) -> _On[T, E, R, X]:
        return _On(self._subscription, kind=kind)

    def merged(self) -> Stream[T | E, Never, R]:
        return self._next(
            _each(self._subscription, Effect[T, E].merged, failures=True)
        )

    def failing_as[F](self, convert: Callable[[E], F]) -> Stream[T, F, R]:
        def converted(item: Effect[T, E]) -> Effect[T, F]:
            return item.failing_as(convert)

        return self._next(_each(self._subscription, converted, failures=True))

    def on_success[F = Never, S = Never](
        self,
        step: Callable[[T], Effect[object, F, S] | Result[object, F]],
    ) -> Stream[T, E | F, R | S]:
        def observed(item: Effect[T, E]) -> Effect[T, E | F, S]:
            return item.on_success(step)

        return self._next(_each(self._subscription, observed))

    def on_failure[F = Never, S = Never](
        self,
        step: Callable[[E], Effect[object, F, S] | Result[object, F]],
    ) -> Stream[T, E | F, R | S]:
        def observed(item: Effect[T, E]) -> Effect[T, E | F, S]:
            return item.on_failure(step)

        return self._next(_each(self._subscription, observed, failures=True))

    def limited(self, *, seconds: float) -> Stream[T, E | TimedOut, R]:
        return self._next(
            partial(_limited_stream, self._subscription, seconds=seconds)
        )

    def ensuring[S = Never](
        self,
        cleanup: Effect[object, Never, S],
    ) -> Stream[T, E, R | S]:
        def ensured(
            work: Effect[None, E, object],
        ) -> Effect[None, E, object]:
            return work.ensuring(cleanup)

        return self._next(
            partial(_subscription.managed, self._subscription, around=ensured)
        )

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

        return self._next(
            partial(
                _subscription.managed, self._subscription, around=traced_work
            )
        )

    def _filtered[U, F](
        self,
        transform: Callable[
            [AsyncIterator[Result[T, E]]], AsyncGenerator[Result[U, F]]
        ],
        /,
    ) -> Stream[U, F, R]:
        return self._next(
            partial(_filtered, self._subscription, transform=transform)
        )

    def _partly(self) -> Subscription[T, E]:
        return partial(_some, self._subscription)

    def _taken(self, count: int, /) -> Stream[T, E, R]:
        source = self._partly()
        transform = partial(_up_to, count=count)
        return self._next(
            partial(
                _filtered,
                source,
                transform=transform,
            )
        )

    def _kept(self, keeps: Callable[[T], bool], /) -> Stream[T, E, R]:
        return self._filtered(partial(_kept, keeps=keeps))

    def chunked(self, size: int, /) -> Stream[FrozenList[T], E, R]:
        return self._filtered(partial(_chunked, size=size))

    def _until(self, stops: Callable[[T], bool], /) -> Stream[T, E, R]:
        source = self._partly()
        transform = partial(_until, stops=stops)
        return self._next(
            partial(
                _filtered,
                source,
                transform=transform,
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
        kind, handling = self._kind, _handling(handle)

        def recovered(
            item: Effect[T, X | Rest],
        ) -> Effect[T | _Joining[U, F] | U, Rest | F, S]:
            return item.on(kind) | handling

        return Stream(_each(self._found, recovered, failures=True))


@final
class _Joining[T, E]:
    __slots__: Sequence[str] = ("stream",)
    stream: Final[Stream[T, E, object]]

    def __init__(self, stream: Stream[T, E, object], /) -> None:
        self.stream = stream


def _runs[U, F](
    found: _Operand[U, F, object] | U,
    /,
) -> TypeIs[Effect[U, F, object]]:
    return isinstance(found, Effect)


async def _applied[T, U, F](
    value: T,
    *,
    step: Callable[[T], _Operand[U, F, object] | U],
    key: object,
) -> Result[_Joining[U, F] | U, F]:
    placed = placed_as(value, step=step, key=key)
    found = await placed if placed is not None else step(value)
    return _joined(await found if _runs(found) else outcome(found))


@final
@stateful
class _Stepping[T, U, F]:
    step: Callable[[T], _Operand[U, F, object] | U]
    key: object

    async def __call__[E](
        self,
        found: Result[_Joining[T, E] | T, E],
        /,
    ) -> Result[_Joining[U, E | F] | U, E | F]:
        await check_cancellation()
        match found:
            case Ok(value):
                if _is_joining(value):
                    return Ok(_Joining(value.stream >> self.step))
                return await _applied(value, step=self.step, key=self.key)
            case failure:
                return Err(failure.error)


@final
@stateful
class _Fused[A, T, E]:
    steps: Pipeline[A, T, E, object]

    def __call__(self, item: Result[A, E], /) -> Effect[T, E, object]:
        return settled(item) >> self.steps


type _Pending = Awaitable[_Pending | None]


async def _advanced(
    found: Awaitable[Result[object, object]],
    /,
    *,
    later: Iterator[_Advance],
    ended: Future[Result[object, object]],
) -> _Pending | None:
    match next(later, None):
        case None:
            return ended.set_result(await found)
        case advance:
            return _advanced(advance(await found), later=later, ended=ended)


@final
@stateful
class _Mapped[A, T, E]:
    source: Subscription[A, E]
    advances: FrozenList[_Advance]
    fused: Pipeline[A, T, E, object] | None

    def __call__(
        self,
    ) -> AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]:
        sharing = shared.get() if all(map(_only_reads, self.advances)) else None
        return _bound(
            partial(_subscription.wanting, self.source, sharing=sharing),
            each=self._on_item,
        )

    async def _on_item(
        self,
        item: Result[A, E],
    ) -> Result[_Joining[T, E] | T, E]:
        ended: Future[Result[object, object]] = (
            get_running_loop().create_future()
        )
        pending = _advanced(item, later=iter(self.advances), ended=ended)
        while (pending := await pending) is not None:
            ...
        return cast("Result[_Joining[T, E] | T, E]", ended.result())


def _stepped(
    advance: _Advance | _Stepping[object, object, object],
    /,
) -> TypeGuard[_Stepping[object, object, object]]:
    return isinstance(advance, _Stepping)


def _only_reads(advance: _Advance, /) -> bool:
    return _stepped(advance) and isinstance(
        advance.step, BuiltinFunctionType | MethodDescriptorType | Declared
    )


def _mapped_source[T, E](
    source: Subscription[T, E] | _Mapped[object, T, E],
) -> TypeIs[_Mapped[object, T, E]]:
    return isinstance(source, _Mapped)


def _fuses[T, U, F, S](
    step: Callable[[T], _Operand[U, F, S] | U],
    /,
) -> TypeGuard[Callable[[T], Effect[U, F, S]]]:
    return isinstance(step, Fuses)


def _stepping[T, U, F](
    step: Callable[[T], _Operand[U, F, object] | U],
    /,
) -> _Advance:
    return cast("_Advance", _Stepping(step=step, key=step_key(step)))


def _fused[A, T, E](steps: Pipeline[A, T, E, object], /) -> _Advance:
    return cast("_Advance", _Fused(steps=steps))


@final
@stateful
class _Given[T]:
    values: Iterable[T]

    def __call__(
        self,
    ) -> AbstractAsyncContextManager[AsyncIterator[Result[T, Never]]]:
        inputs = partial(_ok_inputs, self.values)
        return _source(partial(_read_from, inputs))


@final
@stateful
class _Carrying[A, T, E]:
    values: Iterable[A]
    stage: Observing[A, T, E]

    def __call__(
        self,
    ) -> AbstractAsyncContextManager[AsyncIterator[Result[T, E]]]:
        sharing = shared.get()
        return _source(partial(self.stage.over, self.values, sharing=sharing))


def _given[T, E](
    source: Subscription[T, E] | _Given[T],
    /,
) -> TypeIs[_Given[T]]:
    return isinstance(source, _Given)


def _carrying[T, E](
    source: Subscription[T, E] | _Carrying[object, T, E],
    /,
) -> TypeIs[_Carrying[object, T, E]]:
    return isinstance(source, _Carrying)


def _observes[T, U, F, S](
    step: Callable[[T], _Operand[U, F, S] | U] | Observing[T, U, F],
    /,
) -> TypeGuard[Observing[T, U, F]]:
    return isinstance(step, Observing)


def _carried[T, E, U, F](
    source: Subscription[T, E],
    step: Observing[T, U, F],
    /,
) -> Subscription[U, E | F] | None:
    if _given(source):
        return _Carrying(values=source.values, stage=step)
    if _carrying(source):
        return _Carrying(values=source.values, stage=source.stage.then(step))
    return None


def _mapped[T, E, U, F, S](
    source: Subscription[T, E],
    step: Callable[[T], _Operand[U, F, S] | U],
    /,
) -> Subscription[U, E | F]:
    if _observes(step) and (carried := _carried(source, step)):
        return carried
    if declared(step) and _carrying(source):
        work = cast("Callable[[T], Result[U, F] | U]", step)
        later = Observing(ran=Settling(work=work))
        return _Carrying(values=source.values, stage=source.stage.then(later))
    if _mapped_source(source):
        if source.fused is not None and _fuses(step):
            fused: Pipeline[object, U, E | F, object] = source.fused >> step
            return _Mapped[object, U, E | F](
                source=source.source,
                advances=FrozenList(_fused(fused)),
                fused=fused,
            )
        following = _stepping(step)
        return _Mapped[object, U, E | F](
            source=source.source,
            advances=FrozenList(*source.advances, following),
            fused=None,
        )
    if _fuses(step):
        first = Pipeline[T, U, E | F, object](step)
        return _Mapped[T, U, E | F](
            source=source, advances=FrozenList(_fused(first)), fused=first
        )
    return _Mapped[T, U, E | F](
        source=source,
        advances=FrozenList(_stepping(step)),
        fused=None,
    )


@final
@record
class _Ended: ...


_ended: Final = _Ended()


async def _read_from[T, E](
    reads: _Reads[T, E, object],
) -> AsyncGenerator[Result[T, E]]:
    for work in reads():
        yield await work


def _settled_each[A, X, U, F](
    each: _EachEffect[A, X, U, F],
    item: Result[A, X],
    /,
) -> Effect[_Joining[U, F] | U, F, object]:
    return each(settled(item))


async def _on_failure[A, X, U, F](
    each: _Each[A, X, U, F],
    item: Result[A, X],
    /,
) -> Result[_Joining[U, F] | U, F]:
    match item:
        case Ok():
            return cast("Result[_Joining[U, F] | U, F]", item)
        case _:
            return await each(item)


def _each[A, X, U, F](
    subscription: Subscription[A, X],
    each: _EachEffect[A, X, U, F],
    /,
    *,
    failures: bool = False,
) -> Subscription[U, F]:
    settled_each: _Each[A, X, U, F] = partial(_settled_each, each)
    return partial(
        _bound,
        _alone(subscription),
        each=partial(_on_failure, settled_each) if failures else settled_each,
    )


def _reading[T, E](reads: _Reads[T, E, object]) -> Subscription[T, E]:
    return partial(_source, partial(_read_from, reads))


def _constant[A, U, F, S](
    handle: _Handler[A, U, F, S],
) -> Callable[[A], _Operand[U, F, S] | U]:
    if callable(handle):
        return handle

    def constant(_: A) -> _Operand[U, F, S]:
        return handle

    return constant


def _joining[U, F](found: Stream[U, F, object] | U) -> _Joining[U, F] | U:
    return _Joining(found) if _is_stream(found) else found


def _joined[U, F](
    found: Result[Stream[U, F, object] | U, F],
    /,
) -> Result[_Joining[U, F] | U, F]:
    match found:
        case Ok(value):
            return Ok(_joining(value))
        case failure:
            return Err(failure.error)


def _alone[T, E](subscription: Subscription[T, E], /) -> Subscription[T, E]:
    return partial(_subscription.wanting, subscription, sharing=None)


@asynccontextmanager
async def _some[T, E](
    subscription: Subscription[T, E],
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    granted = shared.get()
    sharing = (
        amend(granted, to(Sharing, every=False))
        if granted is not None
        else None
    )
    async with _subscription.wanting(subscription, sharing=sharing) as items:
        yield items


def _handling[X, U, F, S](
    handle: _Handler[X, U, F, S],
) -> Callable[[X], Effect[_Joining[U, F] | U, F, S]]:
    handling = _constant(handle)

    def recovered(error: X) -> Effect[_Joining[U, F] | U, F, S]:
        return (settled(Err(error)) | handling) >> _joining

    return recovered


def _ok_inputs[T](values: Iterable[T]) -> Iterator[Ok[T]]:
    return (Ok(value) for value in values)


def _require_reusable(source: object, /) -> None:
    match source:
        case Iterator() | AsyncIterator():
            message = "A one-shot iterator cannot start a pipeline. Create it inside a step or @stream."
            raise TypeError(message)
        case _:
            return


@overload
def streamed[T, E = Never, R = Never](
    found: _Operand[T, E, R],
    /,
) -> Stream[T, E, R]: ...


@overload
def streamed[T](found: Collection[T], /) -> Stream[T]: ...


def streamed[T, E, R](
    found: _Operand[T, E, R] | Iterable[T],
    /,
) -> Stream[T, E, R]:
    match found:
        case Stream():
            return found
        case Effect():
            single = partial(iter, (found,))
            return Stream(_reading(single))
        case Ok() | Err():
            single = partial(iter, (settled(found),))
            return Stream(_reading(single))
        case _:
            _require_reusable(found)
            return Stream(
                _Given(values=found),
                unordered=isinstance(found, (set, frozenset)),
            )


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
    return isinstance(source, (str, bytes, PathLike)) or (
        is_dataclass(source) and not isinstance(source, type)
    )


def _raw_input[A](source: A | Collection[A]) -> Stream[A] | Effect[A]:
    _require_reusable(source)
    if _single_input(source):
        return settled(Ok(source))
    if _collection(source):
        return streamed(source)
    return settled(Ok(source))


@final
class _Pipe:
    @overload
    def __rrshift__[T, E, R](
        self,
        source: Stream[T, E, R],
        /,
    ) -> Stream[T, E, R]: ...

    @overload
    def __rrshift__[T, E, R](
        self,
        source: Effect[T, E, R],
        /,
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
        self,
        source: object,
        /,
    ) -> Stream[object, object, object] | Effect[object, object, object]:
        return _started(source)


def _is_operand[A, E, R](source: _Input[A, E, R]) -> TypeIs[_Operand[A, E, R]]:
    return isinstance(source, (Stream, Effect, Ok, Err))


def _started[A, E, R](
    source: _Input[A, E, R],
    /,
) -> Stream[A, E, R] | Effect[A, E, R]:
    if _is_operand(source):
        match source:
            case Ok() | Err():
                return settled(source)
            case _:
                return source
    return _raw_input(source)


pipe: Final = _Pipe()


class _Action[A, B, E, R](Protocol):
    def __call__(self, value: A, /) -> Effect[B, E, R] | Result[B, E] | B: ...


class _Producing[A, B, E, R](Protocol):
    def __call__(self, value: A, /) -> _Operand[B, E, R] | B: ...


type _RequiresRows = Literal["rows"]
type _Rows[A, B, E, R] = Pipeline[A, B, E, R, _RequiresRows]
type _Following[A, B, E, R, M: _RequiresRows = Never] = (
    _Action[A, B, E, R] | Pipeline[A, B, E, R, M]
)


class _Continuation[B, E, R](Protocol):
    def advance(self) -> _Plan[B, E, R] | _Continuation[B, E, R]: ...


@final
@stateful
class _Composed[A, T, B, E, R]:
    previous: _Action[A, T | Stream[T, E, R], E, R]
    following: _Action[T, B, E, R]

    def __call__(self, value: A, /) -> Effect[B, E, R]:
        return Ok(value) >> Pipeline(self)


def _made_result[**P](work: Callable[P, object], /) -> object:
    if wraps_coroutine(work):
        return Effect
    if wraps_async_generator(work):
        return Stream
    return declared_result(work)


def _gives_stream(apply: object, /) -> bool:
    match apply:
        case partial():
            return _gives_stream(cast("object", apply.func))
        case _Composed():
            return _gives_stream(cast("object", apply.following))
        case _:
            declared = _made_result(apply) if callable(apply) else None
            return (get_origin(declared) or declared) is Stream


def _composed[A, B, E, R](
    step: _Action[A, B, E, R],
) -> TypeIs[_Composed[A, object, B, E, R]]:
    return isinstance(step, _Composed)


def _applied_to[A, B, E, R, F, S](
    plan: _Composed[A, object, B, E, R],
    work: _Plan[A, F, S],
    /,
) -> _Plan[B, E | F, R | S]:
    pending: _Continuation[B, E | F, R | S] | _Plan[B, E | F, R | S] = (
        _Building[A, object, B, E | F, R | S](
            work=work,
            previous=plan.previous,
            following=plan.following,
        )
    )
    while not isinstance(pending := pending.advance(), (Effect, Stream)):
        ...
    return pending


@final
@stateful
class _Building[A, T, B, E, R]:
    work: _Plan[A, E, R]
    previous: _Action[A, T, E, R]
    following: _Action[T, B, E, R]

    def advance(self) -> _Plan[B, E, R] | _Continuation[B, E, R]:
        if _composed(self.previous):
            rest = _Composed[object, T, B, E, R](
                previous=self.previous.following, following=self.following
            )
            return _Building[A, object, B, E, R](
                work=self.work, previous=self.previous.previous, following=rest
            )
        progressed = self.work >> self.previous
        if _composed(self.following):
            return _Building[T, object, B, E, R](
                work=progressed,
                previous=self.following.previous,
                following=self.following.following,
            )
        return progressed >> self.following


def _can_follow[A, U, F, S](
    following: _Following[A, U, F, S, _RequiresRows] | ReflectedShift,
    /,
) -> TypeIs[_Following[A, U, F, S, _RequiresRows]]:
    return callable(following) or isinstance(following, Pipeline)


@final
class _Pairing: ...


@final
class _Staging: ...


class Pipeline[A, B, E = Never, R = Never, Needs: _RequiresRows = Never]:
    __slots__: Sequence[str] = ("_apply",)

    def __init__(
        self,
        apply: Callable[[A], Effect[B, E, R] | Result[B, E] | B],
        /,
    ) -> None:
        require_callable(apply)
        self._apply: Final = apply

    @overload
    def __rshift__[T, H, Q, U, F = Never, S = Never](
        self: Pipeline[A, Stream[T, H, Q], E, R, Needs],
        following: _Following[T, U, F, S, _RequiresRows],
        /,
    ) -> _Rows[A, U, E | H | F, R | Q | S]: ...

    @overload
    def __rshift__[U, F = Never](
        self,
        following: _Immediate[B, U, F],
        /,
    ) -> Pipeline[A, U, E | F, R, Needs]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        following: Callable[[B], Effect[U, F, S] | Result[U, F]],
        /,
    ) -> Pipeline[A, U, E | F, R | S, Needs]: ...

    @overload
    def __rshift__[U, F = Never, S = Never, M: _RequiresRows = Never](
        self,
        following: _Following[B, U, F, S, M],
        /,
    ) -> Pipeline[A, U, E | F, R | S, Needs | M]: ...

    def __rshift__[U, F, S, X, H, Q](
        self: Pipeline[A, X, E, R, Needs]
        | Pipeline[A, Stream[X, H, Q], E, R, Needs],
        following: _Following[X, U, F, S, _RequiresRows]
        | _Immediate[X, U, F]
        | ReflectedShift,
        /,
    ) -> object:
        if _pure(following):
            return NotImplemented
        require_body(following)
        if not _can_follow(following):
            return NotImplemented

        action = (
            following._apply if isinstance(following, Pipeline) else following
        )
        if declared(action) and _observing(self._apply):
            work = cast("Callable[[object], Result[U, F] | U]", action)
            first = cast("Observing[A, object, E]", self._apply)
            later = Observing(ran=Settling(work=work))
            return Pipeline(first.then(later))
        return Pipeline(
            _Composed[A, X, U, E | F | H, R | S | Q](
                previous=self._apply, following=action
            )
        )

    @overload
    def __rrshift__[K, V, F, S](
        self: Pipeline[K, V, F, S],
        source: _Pairing,
        /,
    ) -> Pipeline[K, tuple[K, V], F, S]: ...

    @overload
    def __rrshift__[K, V, F, S](
        self: Pipeline[K, V, F, S],
        source: _Staging,
        /,
    ) -> Observing[K, V, F] | None: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pipeline[X, B, E, R],
        source: Result[X, F] | Effect[X, F, S],
        /,
    ) -> Effect[B, E | F, R | S]: ...

    @overload
    def __rrshift__[T, H, Q](
        self: Pipeline[int, Stream[T, H, Q], E, R, Needs],
        source: range,
        /,
    ) -> Stream[T, E | H, R | Q]: ...

    @overload
    def __rrshift__[X, T, H, Q, F = Never, S = Never](
        self: Pipeline[X, Stream[T, H, Q], E, R, Needs],
        source: _Items[X] | Stream[X, F, S],
        /,
    ) -> Stream[T, E | F | H, R | S | Q]: ...

    @overload
    def __rrshift__(
        self: Pipeline[int, B, E, R, Needs],
        source: range,
        /,
    ) -> Stream[B, E, R]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pipeline[X, B, E, R, Needs],
        source: _Items[X] | Stream[X, F, S],
        /,
    ) -> Stream[B, E | F, R | S]: ...

    @overload
    def __rrshift__[X: _Scalar, T, H, Q](
        self: Pipeline[X, Stream[T, H, Q], E, R, Needs],
        source: X,
        /,
    ) -> Stream[T, E | H, R | Q]: ...

    @overload
    def __rrshift__[X: _Scalar](
        self: Pipeline[X, B, E, R],
        source: X,
        /,
    ) -> Effect[B, E, R]: ...

    @overload
    def __rrshift__[X, V, F, S](
        self: Pipeline[X, B, E, R, Needs],
        source: Callable[[V], Stream[X, F, S]],
        /,
    ) -> _Rows[V, B, E | F, R | S]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never](
        self: Pipeline[X, B, E, R, Needs],
        source: _Action[V, X, F, S],
        /,
    ) -> Pipeline[V, B, E | F, R | S, Needs]: ...

    @overload
    def __rrshift__[X, V, F, S](
        self: Pipeline[X, B, E, R, Needs],
        source: _Producing[V, X, F, S],
        /,
    ) -> Pipeline[V, B, E | F, R | S, _RequiresRows]: ...

    def __rrshift__[X, V, F, S, Y, M: _RequiresRows](
        self: Pipeline[X, Y, E, R, M],
        source: _Input[X, F, S] | _Producing[V, X, F, S] | _Pairing | _Staging,
        /,
    ) -> object:
        match source:
            case _Pairing():
                return self._beside()
            case _Staging():
                return self._apply if _observing(self._apply) else None
            case _:
                return self._after(source)

    def _after[X, V, F, S, Y, M: _RequiresRows](
        self: Pipeline[X, Y, E, R, M],
        source: _Input[X, F, S] | _Producing[V, X, F, S],
        /,
    ) -> object:
        if _action(source):
            return Pipeline(
                _Composed[V, X, Y, E | F, R | S](
                    previous=source, following=self._apply
                )
            )
        started = _started(source)
        if _is_operand(source) or not _gives_stream(self._apply):
            return self._applied(started)
        given = cast("Effect[X]", started)
        return self._applied(streamed(given))

    def _beside[K, V, F, S, M: _RequiresRows](
        self: Pipeline[K, V, F, S, M],
    ) -> Pipeline[K, tuple[K, V], F, S]:
        if _observing(self._apply):
            return Pipeline(self._apply.keyed())
        plain = cast("Pipeline[K, V, F, S]", self)
        return Pipeline(partial(_paired, step=plain))

    def on[V, U, F, S, X](
        self: Pipeline[V, U, F, S],
        kind: type[X],
        /,
    ) -> _StepOn[V, U, F, S, X]:
        return _StepOn(self._apply, kind=kind)

    def _applied[F, S](
        self,
        started: _Plan[A, F, S],
        /,
    ) -> _Plan[B, E | F, R | S]:
        if _composed(self._apply):
            return _applied_to(self._apply, started)
        return started >> self._apply


@final
class _Gives: ...


@final
class _OnlyReceives: ...


@final
class _ReceivesOnlyError(TypeError):
    @override
    def __str__(self) -> str:
        return "This end only receives. Nothing flows out of it."


@final
@stateful
class _Writing[E]:
    give: Callable[[bytes], Effect[object, E]]

    def __call__(
        self,
        value: bytes | str,
        /,
    ) -> Effect[bytes | str, E | Malformed]:
        return settled(to_bytes(value)) >> self.give >> partial(_written, value)


def _written[T](value: T, _: object, /) -> Ok[T]:
    return Ok(value)


@final
class Resource[E = Never, Source = _Gives]:
    __slots__: Sequence[str] = ("_receiver", "_source")

    @overload
    def __init__[F](
        self: Resource[F, _OnlyReceives],
        *,
        receiver: Callable[[bytes], Effect[object, F]],
    ) -> None: ...

    @overload
    def __init__[F](
        self: Resource[F, _Gives],
        *,
        receiver: Callable[[bytes], Effect[object, F]],
        source: Effect[bytes, F],
    ) -> None: ...

    def __init__(
        self,
        *,
        receiver: Callable[[bytes], Effect[object, E]],
        source: Effect[bytes, E] | None = None,
    ) -> None:
        self._receiver: Final = Pipeline(_Writing(give=receiver))
        self._source: Final = source

    def receiver(self) -> Pipeline[bytes | str, bytes | str, E | Malformed]:
        return self._receiver

    def source(self) -> Effect[bytes, E]:
        if self._source is None:
            raise _ReceivesOnlyError
        return self._source

    @overload
    def __rshift__[F](
        self: Resource[E, _Gives],
        step: Resource[F, object],
        /,
    ) -> Effect[bytes, E | F]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self: Resource[E, _Gives],
        step: Pipeline[bytes, U, F, S],
        /,
    ) -> Effect[U, E | F, S]: ...

    @overload
    def __rshift__[U, F = Never](
        self: Resource[E, _Gives],
        step: Pure[bytes, U, F] | PureStep[bytes, [], U, F],
        /,
    ) -> Effect[U, E | F]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self: Resource[E, _Gives],
        step: Callable[[bytes], Effect[U, F, S] | Result[U, F]],
        /,
    ) -> Effect[U, E | F, S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self: Resource[E, _Gives],
        step: Callable[[bytes], Effect[U, F, S] | Result[U, F] | U],
        /,
    ) -> Effect[U, E | F, S]: ...

    def __rshift__(self, step: object, /) -> object:
        return self.source() >> cast("Pipeline[bytes, object]", step)

    def __gt__[X](
        self: Resource[E, _Gives],
        runner: Callable[[Effect[bytes, E]], X],
        /,
    ) -> X:
        return runner(self.source())

    @overload
    def __rrshift__[T: bytes, F = Never, S = Never](
        self,
        source: Result[T, F] | Effect[T, F, S],
        /,
    ) -> Effect[T, E | F, S]: ...

    @overload
    def __rrshift__[T: str, F = Never, S = Never](
        self,
        source: Result[T, F] | Effect[T, F, S],
        /,
    ) -> Effect[T, E | Malformed | F, S]: ...

    @overload
    def __rrshift__[T: bytes, F = Never, S = Never](
        self,
        source: _Items[T] | Stream[T, F, S],
        /,
    ) -> Stream[T, E | F, S]: ...

    @overload
    def __rrshift__[T: str, F = Never, S = Never](
        self,
        source: _Items[T] | Stream[T, F, S],
        /,
    ) -> Stream[T, E | Malformed | F, S]: ...

    @overload
    def __rrshift__[T: bytes](self, source: T, /) -> Effect[T, E]: ...

    @overload
    def __rrshift__[T: str](self, source: T, /) -> Effect[T, E | Malformed]: ...

    @overload
    def __rrshift__[T: bytes, V, H, F, S](
        self,
        source: Pipeline[V, Stream[T, H, S], F, S, _RequiresRows],
        /,
    ) -> _Rows[V, T, E | H | F, S]: ...

    @overload
    def __rrshift__[T: str, V, H, F, S](
        self,
        source: Pipeline[V, Stream[T, H, S], F, S, _RequiresRows],
        /,
    ) -> _Rows[V, T, E | Malformed | H | F, S]: ...

    @overload
    def __rrshift__[T: bytes, V, F, S, M: _RequiresRows = Never](
        self,
        source: Pipeline[V, T, F, S, M],
        /,
    ) -> Pipeline[V, T, E | F, S, M]: ...

    @overload
    def __rrshift__[T: str, V, F, S, M: _RequiresRows = Never](
        self,
        source: Pipeline[V, T, F, S, M],
        /,
    ) -> Pipeline[V, T, E | Malformed | F, S, M]: ...

    @overload
    def __rrshift__[T: bytes, V, F, S](
        self,
        source: Callable[[V], Stream[T, F, S]],
        /,
    ) -> _Rows[V, T, E | F, S]: ...

    @overload
    def __rrshift__[T: str, V, F, S](
        self,
        source: Callable[[V], Stream[T, F, S]],
        /,
    ) -> _Rows[V, T, E | Malformed | F, S]: ...

    @overload
    def __rrshift__[T: bytes, V, F = Never, S = Never](
        self,
        source: _Action[V, T, F, S],
        /,
    ) -> Pipeline[V, T, E | F, S]: ...

    @overload
    def __rrshift__[T: str, V, F = Never, S = Never](
        self,
        source: _Action[V, T, F, S],
        /,
    ) -> Pipeline[V, T, E | Malformed | F, S]: ...

    @overload
    def __rrshift__[T: bytes, V, F, S](
        self,
        source: _Producing[V, T, F, S],
        /,
    ) -> Pipeline[V, T, E | F, S, _RequiresRows]: ...

    @overload
    def __rrshift__[T: str, V, F, S](
        self,
        source: _Producing[V, T, F, S],
        /,
    ) -> Pipeline[V, T, E | Malformed | F, S, _RequiresRows]: ...

    def __rrshift__(self, source: object, /) -> object:
        match source:
            case Resource():
                return source.source() >> self._receiver
            case _:
                return cast("Effect[bytes | str]", source) >> self._receiver


@final
@stateful
class _Recovering[A, B, Rest, R, X, U, F, S]:
    apply: Callable[[A], Effect[B, X | Rest, R] | Result[B, X | Rest] | B]
    kind: type[X]
    handle: (
        Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F]
    )

    def __call__(self, value: A, /) -> Effect[B | U, F | Rest, R | S]:
        return (settled(Ok(value)) >> self.apply).on(self.kind) | self.handle


def _observing[A, B, E, R](
    apply: Callable[[A], Effect[B, E, R] | Result[B, E] | B]
    | Observing[A, B, E],
    /,
) -> TypeGuard[Observing[A, B, E]]:
    return isinstance(apply, Observing)


@final
class _StepOn[A, B, E, R, X]:
    __slots__: Sequence[str] = ("_apply", "_kind")

    def __init__(
        self,
        apply: Callable[[A], Effect[B, E, R] | Result[B, E] | B],
        /,
        *,
        kind: type[X],
    ) -> None:
        self._apply: Final = apply
        self._kind: Final[type[X]] = kind

    @overload
    def __or__[U, F = Never, S = Never](
        self: _StepOn[A, B, X, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F]],
    ) -> Pipeline[A, B | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _StepOn[A, B, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F]],
    ) -> Pipeline[A, B | U, F | Rest, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self: _StepOn[A, B, X, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Pipeline[A, B | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _StepOn[A, B, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Pipeline[A, B | U, F | Rest, R | S]: ...

    def __or__[U, F, S, Rest](
        self: _StepOn[A, B, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Pipeline[A, B | U, F | Rest, R | S]:
        match handle:
            case Ok() | Err() if _observing(self._apply):
                return Pipeline(
                    self._apply.recovered(self._kind, handle=handle)
                )
            case _:
                return Pipeline(
                    _Recovering(
                        apply=self._apply, kind=self._kind, handle=handle
                    )
                )


def _or_default[T](found: T | None, /, *, default: T) -> T:
    if found is None:
        return default
    return found


def otherwise[T](default: T, /) -> Pipeline[T | None, T]:
    return Pipeline(partial(_or_default, default=default))


class _Direct(Protocol):
    def __call__(self, *args: object, **kwargs: object) -> object: ...


class _Configuring[A, **P, T](Protocol):
    def bound(self, *args: P.args, **kwargs: P.kwargs) -> Callable[[A], T]: ...


def _configures[A, **P, T](
    work: Callable[Concatenate[A, P], T],
    /,
) -> TypeGuard[_Configuring[A, P, T]]:
    return isinstance(work, Configures)


def _configured[A, **P, T](
    work: Callable[Concatenate[A, P], T],
    /,
    *args: P.args,
    **kwargs: P.kwargs,
) -> Callable[[A], T]:
    if _configures(work):
        return work.bound(*args, **kwargs)
    return partial(work, **kwargs)


@TakesSettings.register
@NeedsSettings.register
@final
@stateful
class Settings[A, **P, B, E = Never, R = Never]:
    work: Callable[Concatenate[A, P], Effect[B, E, R] | Result[B, E] | B]

    @overload
    def __call__[X, T, H, Q](
        self: Settings[X, P, Stream[T, H, Q]],
        value: X,
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Stream[T, H, Q]: ...

    @overload
    def __call__(
        self,
        value: A,
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Effect[B, E, R]: ...

    @overload
    def __call__(
        self,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Pipeline[A, B, E, R]: ...

    def __call__(self, *args: object, **kwargs: object) -> object:
        run: _Direct = cast("_Direct", self.work)
        if args:
            return run(*args, **kwargs)
        return Pipeline(_configured(run, **kwargs))


@TakesSettings.register
@final
class Step[A, **P, B, E = Never, R = Never](Pipeline[A, B, E, R]):
    __slots__: Sequence[str] = ()

    @overload
    def __call__[X, T, H, Q](
        self: Step[X, P, Stream[T, H, Q]],
        value: X,
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Stream[T, H, Q]: ...

    @overload
    def __call__(
        self,
        value: A,
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Effect[B, E, R]: ...

    @overload
    def __call__(
        self,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Pipeline[A, B, E, R]: ...

    def __call__(self, *args: object, **kwargs: object) -> object:
        if args:
            run: _Direct = cast("_Direct", self._apply)
            return run(*args, **kwargs)
        return Pipeline(_configured(self._apply, **kwargs))


_PURE_ONLY: Final = "This @step function returned an effect or a stream. Declare that as its return type."


@final
class _LazyStepError(TypeError):
    @override
    def __str__(self) -> str:
        return _PURE_ONLY


def _settled_now[B, E](found: Result[B, E] | B, /) -> Result[B, E]:
    match found:
        case Ok() | Err():
            return cast("Result[B, E]", found)
        case Effect() | Stream():
            raise _LazyStepError
        case _:
            return Ok(found)


@final
class _Then[A, T, B, E, F]:
    __slots__: Sequence[str] = ("following", "previous")

    def __init__(
        self,
        *,
        previous: Callable[[A], Result[T, E] | T],
        following: Callable[[T], Result[B, F] | B],
    ) -> None:
        self.previous: Final = previous
        self.following: Final = following

    def __call__(self, value: A, /) -> Result[B, E | F]:
        match _settled_now(self.previous(value)):
            case Ok(found):
                return _settled_now(self.following(found))
            case failure:
                return Err(failure.error)

    def lazy(self) -> Pipeline[A, B, E | F]:
        return _lazy(self.previous) >> _lazy(self.following)


def _chained[A, B, E](
    work: Callable[[A], Result[B, E] | B],
    /,
) -> TypeGuard[_Then[A, object, B, E, E]]:
    return isinstance(cast("object", work), _Then)


def _unremembered(work: object, /) -> object:
    match work:
        case Memo():
            return work.work
        case _:
            return work


def _joined_pure[A, T, B, E, F](
    previous: Callable[[A], Result[T, E] | T],
    following: Callable[[T], Result[B, F] | B],
    /,
) -> Callable[[A], Result[B, E | F]]:
    return composed(
        _Then(previous=previous, following=following),
        previous=previous,
        following=following,
    )


@Declared.register
@final
@stateful
class _Declared[A, B, E]:
    work: Callable[[A], Result[B, E] | B]

    def __call__(self, value: A, /) -> Result[B, E] | B:
        return self.work(value)


def _lazy[A, B, E](
    work: Callable[[A], Result[B, E] | B],
    /,
) -> Pipeline[A, B, E]:
    inner = cast("Callable[[A], Result[B, E] | B]", _unremembered(work))
    if _chained(inner):
        return inner.lazy()
    return Pipeline(_Declared(work=work))


class _Immediate[A, B, E](Protocol):
    @property
    def work(self) -> Callable[[A], Result[B, E] | B]: ...


def _before[X, Y, G, U, F, S](
    work: Callable[[X], Result[Y, G] | Y],
    following: _Following[Y, U, F, S, _RequiresRows],
    /,
) -> Pipeline[X, U, G | F, S, _RequiresRows]:
    return _lazy(work) >> following


def _pure[A, B, E](
    following: _Immediate[A, B, E] | object,
    /,
) -> TypeIs[_Immediate[A, B, E]]:
    return isinstance(following, (Pure, PureStep))


def _after[V, X, B, E, F, S](
    work: Callable[[X], Result[B, E] | B],
    source: _Producing[V, X, F, S] | Pipeline[V, X, F, S, _RequiresRows],
    /,
) -> Pipeline[V, B, E | F, S, _RequiresRows]:
    return source >> _lazy(work)


def _continued[X, B, E, F, S](
    work: Callable[[X], Result[B, E] | B],
    source: _Plan[X, F, S],
    /,
) -> _Plan[B, E | F, S]:
    return source >> _lazy(work)


def _entered_unready(_work: object, source: object, /) -> object:
    return require_body(source)


def _entered_ok[X, B, E](
    work: Callable[[X], Result[B, E] | B],
    source: Ok[X],
    /,
) -> Result[B, E]:
    return _settled_now(work(source.value))


def _entered_err[B, F](_work: object, source: Err[F], /) -> Result[B, F]:
    return Err[F, B](source.error)


def _entered_spent(_work: object, source: object, /) -> object:
    return _require_reusable(source)


def _entered_value[X, B, E](
    work: Callable[[X], Result[B, E] | B],
    source: X,
    /,
) -> Result[B, E]:
    return _settled_now(work(source))


def _entered_items[X, B, E](
    work: Callable[[X], Result[B, E] | B],
    source: Collection[X],
    /,
) -> Stream[B, E]:
    return streamed(source) >> _lazy(work)


type _Route = Callable[[object, object], object]


def _routes(
    *,
    single: bool,
) -> Sequence[tuple[tuple[type[object], ...], _Route]]:
    called = () if single else (((Callable,), _after),)
    gathered = () if single else (((Collection,), _entered_items),)
    return cast(
        "Sequence[tuple[tuple[type[object], ...], _Route]]",
        (
            ((Pipeline,), _after),
            ((NeedsBody, NeedsSettings), _entered_unready),
            *called,
            ((Ok,), _entered_ok),
            ((Err,), _entered_err),
            ((Stream, Effect), _continued),
            ((Iterator, AsyncIterator), _entered_spent),
            *gathered,
            ((object,), _entered_value),
        ),
    )


def _single_kind(kind: type[object], /) -> bool:
    return (
        issubclass(kind, (str, bytes))
        or issubclass(kind, cast("type[object]", PathLike))
        or (not issubclass(kind, type) and is_dataclass(kind))
    )


@cache
def _entry(kind: type[object], /) -> _Route:
    routes = _routes(single=_single_kind(kind))
    return next(route for kinds, route in routes if issubclass(kind, kinds))


@final
class Pure[A, B, E = Never]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Callable[[A], Result[B, E] | B], /) -> None:
        self._work: Final = work

    @property
    def work(self) -> Callable[[A], Result[B, E] | B]:
        return self._work

    @overload
    def __rshift__[X, Y, G, U, F = Never](
        self: Pure[X, Y, G],
        following: _Immediate[Y, U, F],
        /,
    ) -> Pure[X, U, G | F]: ...

    @overload
    def __rshift__[X, Y, G, U, F = Never, S = Never](
        self: Pure[X, Y, G],
        following: Callable[[Y], Effect[U, F, S] | Result[U, F]],
        /,
    ) -> Pipeline[X, U, G | F, S]: ...

    @overload
    def __rshift__[X, Y, G, U, F = Never, S = Never, M: _RequiresRows = Never](
        self: Pure[X, Y, G],
        following: _Following[Y, U, F, S, M],
        /,
    ) -> Pipeline[X, U, G | F, S, M]: ...

    def __rshift__[X, Y, G, U, F, S](
        self: Pure[X, Y, G],
        following: _Immediate[Y, U, F]
        | _Following[Y, U, F, S, _RequiresRows]
        | ReflectedShift,
        /,
    ) -> object:
        if _pure(following):
            return Pure(_joined_pure(self.work, following.work))
        if _can_follow(following):
            return _before(self.work, following)
        return NotImplemented

    @overload
    def __rrshift__[F](self, source: Result[A, F], /) -> Result[B, E | F]: ...

    @overload
    def __rrshift__[X: _Scalar](
        self: Pure[X, B, E],
        source: X,
        /,
    ) -> Result[B, E]: ...

    @overload
    def __rrshift__(
        self: Pure[int, B, E],
        source: range,
        /,
    ) -> Stream[B, E]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pure[X, B, E],
        source: _Items[X] | Stream[X, F, S],
        /,
    ) -> Stream[B, E | F, S]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pure[X, B, E],
        source: Effect[X, F, S],
        /,
    ) -> Effect[B, E | F, S]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never](
        self: Pure[X, B, E],
        source: Callable[[V], Stream[X, F, S]],
        /,
    ) -> _Rows[V, B, E | F, S]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never, M: _RequiresRows = Never](
        self: Pure[X, B, E],
        source: _Following[V, X, F, S, M],
        /,
    ) -> Pipeline[V, B, E | F, S, M]: ...

    def __rrshift__[X, V, F, S](
        self: Pure[X, B, E],
        source: _Input[X, F, S]
        | _Producing[V, X, F, S]
        | Pipeline[V, X, F, S, _RequiresRows],
        /,
    ) -> object:
        return _entry(type(source))(self._work, source)


@TakesSettings.register
@final
class PureStep[A, **P, B, E = Never, W = Result[B, E] | B]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Ready[A, P, Result[B, E] | B], /) -> None:
        self._work: Final = work

    @overload
    def __call__(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> W: ...

    @overload
    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Pure[A, B, E]: ...

    def __call__(self, *args: object, **kwargs: object) -> object:
        if args:
            run: _Direct = cast("_Direct", self._work)
            return run(*args, **kwargs)
        return Pure(partial(self._work, **kwargs))

    @property
    def work(self) -> Callable[[A], Result[B, E] | B]:
        return self._work

    @overload
    def __rshift__[X, Y, G, U, F = Never](
        self: PureStep[X, P, Y, G],
        following: _Immediate[Y, U, F],
        /,
    ) -> Pure[X, U, G | F]: ...

    @overload
    def __rshift__[X, Y, G, U, F = Never, S = Never](
        self: PureStep[X, P, Y, G],
        following: Callable[[Y], Effect[U, F, S] | Result[U, F]],
        /,
    ) -> Pipeline[X, U, G | F, S]: ...

    @overload
    def __rshift__[X, Y, G, U, F = Never, S = Never, M: _RequiresRows = Never](
        self: PureStep[X, P, Y, G],
        following: _Following[Y, U, F, S, M],
        /,
    ) -> Pipeline[X, U, G | F, S, M]: ...

    def __rshift__[X, Y, G, U, F, S](
        self: PureStep[X, P, Y, G],
        following: _Immediate[Y, U, F]
        | _Following[Y, U, F, S, _RequiresRows]
        | ReflectedShift,
        /,
    ) -> object:
        if _pure(following):
            return Pure(_joined_pure(self.work, following.work))
        if _can_follow(following):
            return _before(self.work, following)
        return NotImplemented

    @overload
    def __rrshift__[F](self, source: Result[A, F], /) -> Result[B, E | F]: ...

    @overload
    def __rrshift__[X: _Scalar](
        self: PureStep[X, P, B, E],
        source: X,
        /,
    ) -> Result[B, E]: ...

    @overload
    def __rrshift__(
        self: PureStep[int, P, B, E],
        source: range,
        /,
    ) -> Stream[B, E]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: PureStep[X, P, B, E],
        source: _Items[X] | Stream[X, F, S],
        /,
    ) -> Stream[B, E | F, S]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: PureStep[X, P, B, E],
        source: Effect[X, F, S],
        /,
    ) -> Effect[B, E | F, S]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never](
        self: PureStep[X, P, B, E],
        source: Callable[[V], Stream[X, F, S]],
        /,
    ) -> _Rows[V, B, E | F, S]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never, M: _RequiresRows = Never](
        self: PureStep[X, P, B, E],
        source: _Following[V, X, F, S, M],
        /,
    ) -> Pipeline[V, B, E | F, S, M]: ...

    def __rrshift__[X, V, F, S](
        self: PureStep[X, P, B, E],
        source: _Input[X, F, S]
        | _Producing[V, X, F, S]
        | Pipeline[V, X, F, S, _RequiresRows],
        /,
    ) -> object:
        return _entry(type(source))(self._work, source)


@TakesSettings.register
@NeedsSettings.register
@final
@stateful
class PureSettings[A, **P, B, E = Never, W = Result[B, E] | B]:
    work: Callable[Concatenate[A, P], Result[B, E] | B]

    @overload
    def __call__(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> W: ...

    @overload
    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Pure[A, B, E]: ...

    def __call__(self, *args: object, **kwargs: object) -> object:
        if args:
            run: _Direct = cast("_Direct", self.work)
            return run(*args, **kwargs)
        return Pure(partial(self.work, **kwargs))


_ONE_KIND: Final = (
    "A @step function returns an effect or a stream, or it returns a plain "
    "value or a Result. Its declared return type mixes the two."
)


def _lazy_kind(declared: object, /) -> bool:
    match declared:
        case TypeAliasType(__value__=object() as named):
            return _lazy_kind(named)
        case _:
            pass
    origin: object = get_origin(declared) or declared
    if origin is UnionType:
        members = cast("tuple[object, ...]", get_args(declared))
        kinds = FrozenList.of(_lazy_kind(member) for member in members)
        if any(kinds) and not all(kinds):
            raise TypeError(_ONE_KIND)
        return any(kinds)
    return origin is Effect or origin is Stream or origin is Steps


@overload
def step[A, **P, B, E = Never, R = Never](
    work: Callable[Concatenate[A, P], Effect[B, E, R]],
    /,
) -> Step[A, P, B, E, R]: ...


@overload
def step[A, **P, T, H = Never, Q = Never](
    work: Callable[Concatenate[A, P], Stream[T, H, Q]],
    /,
) -> Step[A, P, Stream[T, H, Q]]: ...


@overload
def step[A, **P, B, E](
    work: Callable[Concatenate[A, P], Result[B, E]],
    /,
) -> PureStep[A, P, B, E, Result[B, E]]: ...


@overload
def step[A, **P, B](work: Ready[A, P, B], /) -> PureStep[A, P, B, Never, B]: ...


@overload
def step[A, **P, B](
    work: Callable[Concatenate[A, P], B],
    /,
) -> PureSettings[A, P, B, Never, B]: ...


def step[A, **P, B, E, R](
    work: Ready[A, P, Effect[B, E, R] | Result[B, E] | B]
    | Callable[Concatenate[A, P], Effect[B, E, R] | Result[B, E] | B],
    /,
) -> (
    Step[A, P, B, E, R]
    | Settings[A, P, B, E, R]
    | PureStep[A, P, B, E]
    | PureSettings[A, P, B, E]
):
    require_callable(work)
    ready = takes_one_input(work)
    made = _made_result(work)
    if _lazy_kind(made):
        return Step(work) if ready else Settings(work=work)
    kept = remembered(
        cast("Callable[Concatenate[A, P], Result[B, E] | B]", work),
        returns=made,
    )
    if ready:
        return PureStep(cast("Ready[A, P, Result[B, E] | B]", kept))
    return PureSettings(work=kept)


async def _in_order[T, E](
    work: Iterable[Effect[T, E, object]],
    *,
    spaced: float,
) -> Result[FrozenList[T], E]:
    gate = StartGate(spaced)

    async def items() -> AsyncGenerator[Result[T, E]]:
        for item in work:
            if spaced:
                await passed(gate)
            yield await item

    async with aclosing(items()) as results:
        return await materialized(results)


async def _carried_together[T, U, F](
    stage: Observing[T, U, F],
    values: Collection[T],
    /,
) -> Result[FrozenList[U], F]:
    carried = stage.over(values, sharing=Sharing(every=True))
    async with aclosing(carried) as results:
        return await materialized(results)


@runtime_checkable
class _Closable(Protocol):
    def close(self) -> object: ...


def each[T, U, F = Never, S = Never](
    step: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
    | Pipeline[T, U, F, S]
    | _Immediate[T, U, F],
    *,
    at_once: int | None = 1,
    spaced: float = 0,
) -> Pipeline[Iterable[T], FrozenList[U], F, S]:
    if _pure(step):
        return each(_lazy(step.work), at_once=at_once, spaced=spaced)
    require_step(step, Pipeline)
    stage = _Staging() >> step if isinstance(step, Pipeline) else None
    together = stage is not None and at_once == 1 and spaced == 0

    async def process(values: Iterable[T]) -> Result[FrozenList[U], F]:
        match values:
            case Collection() if stage is not None and together:
                return await _carried_together(stage, values)
            case _:
                pass
        rows = iter(values)
        with closing(rows) if isinstance(rows, _Closable) else nullcontext():
            work = (Ok(value) >> step for value in rows)
            if at_once == 1:
                return await _in_order(work, spaced=spaced)
            return await _batch.collected(
                work, at_once=_batch.bounded(at_once), spaced=spaced
            )

    def batch(values: Iterable[T]) -> Effect[FrozenList[U], F, S]:
        return Effect(partial(process, values))

    return Pipeline(batch)


def _action[V, X, F, S](
    source: _Input[X, F, S] | _Producing[V, X, F, S],
    /,
) -> TypeIs[_Producing[V, X, F, S]]:
    require_body(source)
    return callable(source) and not _single_input(source)


def stream[**P, T, E](
    work: Callable[P, AsyncGenerator[Result[T, E]]],
) -> Callable[P, Stream[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Stream[T, E]:
        call = partial(work, *args, **kwargs)
        return Stream(partial(_source, call))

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
        match item:
            case Err():
                return
            case _:
                pass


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
        match await each(item):
            case Ok(value) if not _is_joining(value):
                yield Ok(value)
            case following:
                async for result in _resolved(following, inner=inner):
                    yield result
                    match result:
                        case Err():
                            return
                        case _:
                            pass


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
    items: AsyncIterator[Result[T, E]],
    *,
    stops: Callable[[T], bool],
) -> AsyncGenerator[Result[T, E]]:
    async for item in items:
        yield item
        match item:
            case Ok() if stops(item.value):
                return
            case _:
                pass


async def _kept[T, E](
    items: AsyncIterator[Result[T, E]],
    *,
    keeps: Callable[[T], bool],
) -> AsyncGenerator[Result[T, E]]:
    async for item in items:
        match item:
            case Ok() if not keeps(item.value):
                pass
            case _:
                yield item


async def _up_to[T, E](
    pulled: AsyncIterator[Result[T, E]],
    *,
    count: int,
) -> AsyncGenerator[Result[T, E]]:
    for _ in range(count):
        match await anext(pulled, _ended):
            case _Ended():
                return
            case item:
                yield item


def _grouped[T, E](
    chunk: Sequence[Result[T, E]],
) -> Iterator[Result[FrozenList[T], E]]:
    if values := FrozenList.of(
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
    items: AsyncIterator[Result[T, E]],
    *,
    size: int,
) -> AsyncGenerator[Result[FrozenList[T], E]]:
    while chunk := [item async for item in _up_to(items, count=size)]:
        for grouped in _grouped(chunk):
            yield grouped


@asynccontextmanager
async def _limited_stream[T, E](
    subscription: Subscription[T, E],
    *,
    seconds: float,
) -> AsyncGenerator[AsyncIterator[Result[T, E | TimedOut]]]:
    async with (
        _subscription.managed(subscription) as items,
        aclosing(_limited(items, seconds=seconds)) as limited,
    ):
        yield limited


async def _limited[T, E](
    items: AsyncIterator[Result[T, E]],
    *,
    seconds: float,
) -> AsyncGenerator[Result[T, E | TimedOut]]:
    deadline = get_running_loop().time() + seconds
    late = Err(TimedOut(seconds=seconds))
    while True:
        item = await before_deadline(
            anext(items, _ended),
            seconds=deadline - get_running_loop().time(),
            otherwise=late,
        )
        match item:
            case Ok():
                yield item
            case Err():
                yield item
                return
            case _:
                return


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
    subscription: Subscription[T, E],
    *,
    other: Subscription[T, E],
) -> AsyncGenerator[AsyncIterator[Result[T, E]]]:
    channel: tuple[
        MemoryObjectSendStream[Result[T, E]],
        MemoryObjectReceiveStream[Result[T, E]],
    ] = memory_channel()
    send, receive = channel
    with send, receive:
        async with task_group() as group:
            mine, theirs = send.clone(), send.clone()
            _ = group.start_soon(partial(_offer, subscription, supply=mine))
            _ = group.start_soon(partial(_offer, other, supply=theirs))
            send.close()
            async with aclosing(_through_failure(receive)) as items:
                try:
                    yield items
                finally:
                    group.cancel()


def _beside[K, V](key: K, value: V, /) -> tuple[K, V]:
    return key, value


def _paired[K, V, F, S](
    key: K,
    /,
    *,
    step: Callable[[K], Effect[V, F, S] | Result[V, F] | V]
    | Pipeline[K, V, F, S],
) -> Effect[tuple[K, V], F, S]:
    return (Ok(key) >> step) >> partial(_beside, key)


def keyed[K, V, F = Never, S = Never](
    step: Callable[[K], Effect[V, F, S] | Result[V, F] | V]
    | Pipeline[K, V, F, S]
    | _Immediate[K, V, F],
    /,
) -> Pipeline[K, tuple[K, V], F, S]:
    if _pure(step):
        return keyed(_lazy(step.work))
    match step:
        case Pipeline():
            return _Pairing() >> step
        case _:
            require_step(step, Pipeline)
            return Pipeline(partial(_paired, step=step))


def aside[A, F = Never, S = Never](
    side: Pipeline[A, object, F, S],
    /,
) -> Pipeline[A, A, F, S]:
    require_step(side, Pipeline)

    def beside(value: A) -> Effect[A, F, S]:
        def unchanged(_: object) -> A:
            return value

        return (Ok(value) >> side) >> unchanged

    return Pipeline(beside)


type _Arrange = Callable[[Iterable[object]], Iterable[object]]


@final
@stateful
class _Arranged:
    earlier: _Arrange
    later: _Arrange

    def __call__(self, items: Iterable[object], /) -> Iterable[object]:
        return self.later(self.earlier(items))


@final
@stateful
class _Closed[Out]:
    arrange: _Arrange
    close: Callable[[Iterable[object]], Out]

    def __call__(self, items: Iterable[object], /) -> Out:
        return self.close(self.arrange(items))


@final
@stateful
class Gathering[T, E = Never, R = Never]:
    source: Stream[T, E, R]
    arrange: _Arrange = iter
    rearranged: bool = False

    def _then[U](
        self,
        later: Callable[[Iterable[U]], Iterable[object]],
        /,
    ) -> Gathering[T, E, R]:
        return Gathering(
            source=self.source,
            arrange=_Arranged(
                earlier=self.arrange, later=cast("_Arrange", later)
            ),
            rearranged=True,
        )

    def _closed[U, Out](
        self,
        close: Callable[[Iterable[U]], Out],
        /,
    ) -> Effect[Out, E, R]:
        return (self.source ^ FrozenList) >> _Closed(
            arrange=self.arrange,
            close=cast("Callable[[Iterable[object]], Out]", close),
        )

    @overload
    def __xor__(
        self,
        part: Ordered[T] | Taken | Until[T],
        /,
    ) -> Gathering[T, E, R]: ...

    @overload
    def __xor__(
        self,
        part: type[FrozenList[object]],
        /,
    ) -> Effect[FrozenList[T], E, R]: ...

    @overload
    def __xor__(
        self,
        part: type[FrozenOrderedSet[object]],
        /,
    ) -> Effect[FrozenOrderedSet[T], E, R]: ...

    @overload
    def __xor__[K, V, G, S](
        self: Gathering[tuple[K, V], G, S],
        part: type[FrozenOrderedDict[object, object]],
        /,
    ) -> Effect[FrozenOrderedDict[K, V], G, S]: ...

    @overload
    def __xor__[Out](self, part: Reduction[T, Out], /) -> Effect[Out, E, R]: ...

    def __xor__(
        self,
        part: Ordered[T]
        | Taken
        | Until[T]
        | type[object]
        | Reduction[T, object],
        /,
    ) -> Gathering[T, E, R] | Effect[object, object, object]:
        match part:
            case Ordered():
                return self._then(part.arranged)
            case Taken() | Until():
                return self._limited(part)
            case Reduction():
                return self._closed(part.reduced)
            case _:
                return self._closed(_closing(part))

    def _limited(self, part: Taken | Until[T], /) -> Gathering[T, E, R]:
        if self.rearranged:
            return self._then(part.arranged)
        return self.source ^ part


@final
class _NoCollectionError(TypeError):
    @override
    def __str__(self) -> str:
        return (
            "Close the collection step with FrozenList, FrozenOrderedSet, "
            "FrozenOrderedDict or a reduction."
        )


_READERS: Final[Mapping[type[object], Callable[[Iterable[object]], object]]] = (
    FrozenOrderedDict.of({
        FrozenList: FrozenList[object].of,
        FrozenOrderedSet: FrozenOrderedSet[object].of,
        FrozenOrderedDict: cast(
            "Callable[[Iterable[object]], object]",
            FrozenOrderedDict[object, object].of_pairs,
        ),
    })
)


def _closing(found: type[object], /) -> Callable[[Iterable[object]], object]:
    match _READERS.get(found):
        case None:
            raise _NoCollectionError
        case reader:
            return reader


@final
@record
class Timed[V]:
    value: V
    seconds: float


@do
def _clocked[K, V, F, S](
    item: K,
    /,
    *,
    step: Callable[[K], Effect[V, F, S] | Result[V, F] | V]
    | Pipeline[K, V, F, S],
) -> Steps[Timed[V], F, S | Clock]:
    clock = yield from Clock.need()
    started = clock.now()
    value = yield from (Ok(item) >> step)
    seconds = (clock.now() - started).total_seconds()
    return Timed(value=value, seconds=seconds)


def timed[K, V, F = Never, S = Never](
    step: Callable[[K], Effect[V, F, S] | Result[V, F] | V]
    | Pipeline[K, V, F, S]
    | _Immediate[K, V, F],
    /,
) -> Pipeline[K, Timed[V], F, S | Clock]:
    if _pure(step):
        return timed(_lazy(step.work))
    require_step(step, Pipeline)
    return Pipeline(partial(_clocked, step=step))


@final
@stateful
class Kept[T]:
    keeps: Callable[[T], bool]


def kept[T](keeps: Callable[[T], bool], /) -> Kept[T]:
    require_callable(keeps)
    return Kept(keeps=keeps)
