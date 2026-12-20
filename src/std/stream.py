from asyncio import get_running_loop, sleep
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
)
from functools import partial, wraps
from itertools import repeat
from operator import not_
from pathlib import Path
from types import NotImplementedType
from typing import Final, Never, Protocol, TypeGuard, TypeIs, final, overload
lazy from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
lazy from io import TextIOWrapper
lazy from os import PathLike

lazy from _typeshed import DataclassInstance
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from std import _blocking, _subscription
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
from std._steps import require_body
from std.collections import FrozenList, OrderedCollection
from std.effect import (
    Attribute,
    Effect,
    TimedOut,
    Tracer,
    entered,
    settled,
)
from std.record import record, stateful
from std.result import Err, Ok, ReflectedShift, Result

type _Operand[T, E, R] = Stream[T, E, R] | Effect[T, E, R] | Result[T, E]
type _Input[A, E, R] = A | Collection[A] | _Operand[A, E, R]
type _Handler[A, T, E, R] = (
    Callable[[A], _Operand[T, E, R] | T] | _Operand[T, E, R]
)
type _Each[A, X, U, F] = Callable[
    [Effect[A, X]], Effect[_Joining[U, F] | U, F, object]
]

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
        return _subscription.managed(self._subscription)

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
                return _subscription.consumed(
                    self._subscription, by=materialized
                )
            case FindWhere():
                return _subscription.consumed(
                    self._subscription, by=finish.matching
                )
            case _:
                return NotImplemented

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, step: Callable[[T], Stream[U, F, S]]
    ) -> Stream[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, step: Callable[[T], _Operand[U, F, S] | U]
    ) -> Stream[U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self,
        step: Callable[[T], _Operand[U, F, S] | U] | ReflectedShift,
    ) -> NotImplementedType | Stream[U, E | F, R | S]:
        require_body(step)
        if not callable(step):
            return NotImplemented
        if _wrapped_step(step):
            return self >> step.call

        def followed(
            item: Effect[T, E],
        ) -> Effect[_Joining[U, F] | U, E | F, S]:
            return item >> step >> _joining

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

        return Stream(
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

        return Stream(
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
    handle: _Handler[A, U, F, S],
) -> Callable[[A], _Operand[U, F, S] | U]:
    if callable(handle):
        return handle

    def constant(_: A) -> _Operand[U, F, S]:
        return handle

    return constant


def _joining[U, F](found: Stream[U, F, object] | U) -> _Joining[U, F] | U:
    return _Joining(found) if _is_stream(found) else found


def _handling[X, U, F, S](
    handle: _Handler[X, U, F, S],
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
        return _started(source)


def _is_operand[A, E, R](source: _Input[A, E, R]) -> TypeIs[_Operand[A, E, R]]:
    return isinstance(source, (Stream, Effect, Ok, Err))


def _started[A, E, R](
    source: _Input[A, E, R], /
) -> Stream[A, E, R] | Effect[A, E, R]:
    if _is_operand(source):
        if isinstance(source, (Ok, Err)):
            return settled(source)
        return source
    return _raw_input(source)


pipe: Final = _Pipe()


@final
class _PipelineStep[A, B]:
    __slots__: Sequence[str] = ("_call",)

    def __init__(self, call: Callable[[A], B], /) -> None:
        require_body(call)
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
    ) -> Pipeline[V, U, E | F, R | S]: ...

    @overload
    def __rshift__[V, T, U, E, R, F = Never](
        self: _PipelineStep[V, Effect[T, E, R]],
        following: Callable[[T], Result[U, F] | U],
        /,
    ) -> Pipeline[V, U, E | F, R]: ...

    @overload
    def __rshift__[V, T, U, F, S, E = Never](
        self: _PipelineStep[V, Effect[T, E, S] | Result[T, E] | T],
        following: Callable[[T], Effect[U, F, S]],
        /,
    ) -> Pipeline[V, U, E | F, S]: ...

    @overload
    def __rshift__[V, T, U, E, F = Never](
        self: _PipelineStep[V, Result[T, E]],
        following: Callable[[T], Result[U, F] | U],
        /,
    ) -> Pipeline[V, U, E | F]: ...

    @overload
    def __rshift__[V, T, U, F, E = Never, R = Never](
        self: _PipelineStep[V, Effect[T, E, R] | Result[T, E] | T],
        following: Callable[[T], Result[U, F]],
        /,
    ) -> Pipeline[V, U, E | F, R]: ...

    @overload
    def __rshift__[V, T, U, E = Never, R = Never](
        self: _PipelineStep[V, Effect[T, E, R] | Result[T, E] | T],
        following: Callable[[T], U],
        /,
    ) -> Pipeline[V, U, E, R]: ...

    def __rshift__[V, T, U, E, R, F, S](
        self: _PipelineStep[V, Effect[T, E, R] | Result[T, E] | T],
        following: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
        | ReflectedShift,
        /,
    ) -> Pipeline[V, U, E | F, R | S] | NotImplementedType:
        require_body(following)
        if not callable(following):
            return NotImplemented
        next_step = following.call if _wrapped_step(following) else following

        return Pipeline(
            _Composed[V, T, U, E | F, R | S](
                previous=self.call, following=next_step
            )
        )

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
    step: _Handler[A, T, E, R],
) -> TypeIs[_PipelineStep[A, _Operand[T, E, R] | T]]:
    return isinstance(step, _PipelineStep)


type PipelineStep[A, B] = _PipelineStep[A, B]


step: Final = _PipelineStep


type _Action[A, B, E, R] = Callable[[A], Effect[B, E, R] | Result[B, E] | B]
type _Following[A, B, E, R] = _Action[A, B, E, R] | Pipeline[A, B, E, R]


class _Continuation[B, E, R](Protocol):
    def advance(self) -> Effect[B, E, R] | _Continuation[B, E, R]: ...


@final
@stateful
class _Composed[A, T, B, E, R]:
    previous: _Action[A, T, E, R]
    following: _Action[T, B, E, R]

    def __call__(self, value: A, /) -> Effect[B, E, R]:
        pending: _Continuation[B, E, R] | Effect[B, E, R] = _Building[
            A, T, B, E, R
        ](
            work=settled(Ok(value)),
            previous=self.previous,
            following=self.following,
        )
        while not isinstance(pending := pending.advance(), Effect):
            ...
        return pending


def _composed[A, B, E, R](
    step: _Action[A, B, E, R],
) -> TypeIs[_Composed[A, object, B, E, R]]:
    return isinstance(step, _Composed)


@final
@stateful
class _Building[A, T, B, E, R]:
    work: Effect[A, E, R]
    previous: _Action[A, T, E, R]
    following: _Action[T, B, E, R]

    def advance(self) -> Effect[B, E, R] | _Continuation[B, E, R]:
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
    following: _Following[A, U, F, S] | ReflectedShift, /
) -> TypeIs[_Following[A, U, F, S]]:
    return callable(following) or isinstance(following, Pipeline)


@final
class Pipeline[A, B, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_apply",)

    def __init__(self, apply: Callable[[A], Effect[B, E, R]], /) -> None:
        require_body(apply)
        self._apply: Final = apply

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, following: Callable[[B], Effect[U, F, S] | Result[U, F]], /
    ) -> Pipeline[A, U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        following: _Following[B, U, F, S],
        /,
    ) -> Pipeline[A, U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self,
        following: _Following[B, U, F, S] | ReflectedShift,
        /,
    ) -> Pipeline[A, U, E | F, R | S] | NotImplementedType:
        require_body(following)
        if not _can_follow(following):
            return NotImplemented

        action = (
            following._apply if isinstance(following, Pipeline) else following
        )
        return Pipeline(
            _Composed[A, B, U, E | F, R | S](
                previous=self._apply, following=action
            )
        )

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pipeline[X, B, E, R], source: Result[X, F] | Effect[X, F, S], /
    ) -> Effect[B, E | F, R | S]: ...

    @overload
    def __rrshift__(
        self: Pipeline[int, B, E, R], source: range, /
    ) -> Stream[B, E, R]: ...

    @overload
    def __rrshift__[X, F = Never, S = Never](
        self: Pipeline[X, B, E, R], source: _Items[X] | Stream[X, F, S], /
    ) -> Stream[B, E | F, R | S]: ...

    @overload
    def __rrshift__[X: _Scalar](
        self: Pipeline[X, B, E, R], source: X, /
    ) -> Effect[B, E, R]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never](
        self: Pipeline[X, B, E, R], source: _ProducerStep[V, X, F, S], /
    ) -> Pipeline[V, B, E | F, R | S]: ...

    def __rrshift__[X, V, F, S](
        self: Pipeline[X, B, E, R],
        source: _Input[X, F, S] | _ProducerStep[V, X, F, S],
        /,
    ) -> object:
        if _is_producer_step(source):
            return source >> self._apply
        return _started(source) >> self._apply


type _ProducerStep[V, A, F, S] = (
    Pipeline[V, A, F, S]
    | PipelineStep[V, A]
    | PipelineStep[V, Result[A, F]]
    | PipelineStep[V, Effect[A, F, S]]
)


def _is_producer_step[V, X, F, S](
    source: _Input[X, F, S] | _ProducerStep[V, X, F, S], /
) -> TypeIs[_ProducerStep[V, X, F, S]]:
    return isinstance(source, (Pipeline, _PipelineStep))


@final
@stateful
class _Destination[D, T]:
    finish: Callable[[D], T]

    def __rshift__(self, target: D, /) -> T:
        return self.finish(target)


@final
class PipelineWriter[A, D, E = Never, R = Never, B = None]:
    __slots__: Sequence[str] = ("_bind",)

    def __init__(self, bind: Callable[[D], Pipeline[A, B, E, R]]) -> None:
        self._bind: Final = bind

    def __rshift__(self, target: D, /) -> Pipeline[A, B, E, R]:
        return self._bind(target)

    @overload
    def __rrshift__[Services](
        self: PipelineWriter[int, D, E, Services, B], source: range, /
    ) -> _Destination[D, Stream[B, E, Services]]: ...

    @overload
    def __rrshift__[X, Services, F = Never, S = Never](
        self: PipelineWriter[X, D, E, Services, B],
        source: _Items[X] | Stream[X, F, S],
        /,
    ) -> _Destination[D, Stream[B, E | F, Services | S]]: ...

    @overload
    def __rrshift__[X: _Scalar, Services](
        self: PipelineWriter[X, D, E, Services, B], source: X, /
    ) -> _Destination[D, Effect[B, E, Services]]: ...

    @overload
    def __rrshift__[X, Services, F = Never, S = Never](
        self: PipelineWriter[X, D, E, Services, B],
        source: Result[X, F] | Effect[X, F, S],
        /,
    ) -> _Destination[D, Effect[B, E | F, Services | S]]: ...

    @overload
    def __rrshift__[X, V, F = Never, S = Never](
        self: PipelineWriter[X, D, E, R, B],
        source: _ProducerStep[V, X, F, S],
        /,
    ) -> PipelineWriter[V, D, E | F, R | S, B]: ...

    def __rrshift__[X, V, F, S](
        self: PipelineWriter[X, D, E, R, B],
        source: _Input[X, F, S] | _ProducerStep[V, X, F, S],
        /,
    ) -> object:
        if _is_producer_step(source):

            def bind(
                target: D,
            ) -> Pipeline[V, B, E | F, R | S]:
                return source >> (self >> target)

            return PipelineWriter(bind)

        def finish(
            target: D,
        ) -> Effect[B, E | F, R | S] | Stream[B, E | F, R | S]:
            return _started(source) >> (self >> target)

        return _Destination(finish=finish)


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
        _subscription.managed(subscription) as items,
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
    read = _blocking.call(partial(file.readlines, block_size), catching=OSError)

    def reads() -> Iterator[Effect[Sequence[str], OSError]]:
        return repeat(read)

    return Stream(_reading(reads)).until(not_)


def _unterminated(block: Sequence[str]) -> Stream[str]:
    return streamed(FrozenList(line.removesuffix("\n") for line in block))


def file_lines(
    path: Path, /, *, block_size: int = _block_size
) -> Stream[str, OSError]:
    opened = entered(partial(path.open, encoding="utf-8"), catching=OSError)
    blocks = streamed(opened) >> partial(_blocks, block_size=block_size)
    return Stream(_subscription.in_scope(blocks.subscribed)) >> _unterminated
