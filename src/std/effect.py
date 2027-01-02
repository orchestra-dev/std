from asyncio import (
    CancelledError,
    Future,
    current_task,
    get_running_loop,
    sleep,
)
from collections.abc import Mapping
from contextlib import (
    AbstractAsyncContextManager,
    closing,
    contextmanager,
    suppress,
)
from contextvars import ContextVar
from functools import partial, wraps
from itertools import chain
from secrets import token_hex
from time import time_ns
from types import NotImplementedType
from typing import (
    Final,
    Never,
    Protocol,
    Self,
    TypeGuard,
    TypeIs,
    final,
    overload,
)
lazy from collections.abc import (
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Sequence,
)
lazy from contextlib import AbstractContextManager
lazy from datetime import datetime
lazy from types import TracebackType

from anyio import TaskCancelled, TaskHandle
lazy from _typeshed import DataclassInstance

from std import _batch, _bindings, _scope
from std._consume import FindWhere, Reduction, Reflected
from std._placement import placed_call
from std._scope import (
    FailedError,
    Opened,
    before_deadline,
    check_cancellation,
    current_scope,
    finalized,
    no_attributes,
    ran,
    released_after,
)
from std._steps import (
    Declared,
    Extends,
    Fuses,
    require_body,
    takes_settings,
)
from std.collections import FrozenList, FrozenOrderedDict, OrderedMapping
from std.record import record, stateful
from std.result import (
    Defect,
    Err,
    Ok,
    Partition,
    ReflectedShift,
    Result,
    failing,
    outcome,
)


@final
@record
class TimedOut:
    seconds: float


@final
@record
class Cancelled: ...


type Exit[T, E] = Result[T, E] | Defect | Cancelled
type Ending = Exit[None, object]
type Catch[X] = type[X] | tuple[type[X], ...]


@final
class _Parts[E]:
    __slots__: Sequence[str] = ("_fed", "_parts")

    def __init__(self, parts: Sequence[_Builds[E]], /, *, fed: bool) -> None:
        self._parts: Final[Sequence[_Builds[E]]] = parts
        self._fed: Final = fed

    def tags(self) -> Iterator[type]:
        return chain.from_iterable(part.tags() for part in self._parts)

    async def services(self, scope: Opened) -> Result[_bindings.Services, E]:
        return await _built_in_turn(
            scope, parts=self._parts, earlier=_bindings.empty, fed=self._fed
        )


type _Builds[E] = _bindings.Build[E] | _Parts[E]
_nothing: Final[_Parts[Never]] = _Parts((), fed=False)


@final
class Provides[R, E = Never, S = Never]:
    __slots__: Sequence[str] = ("_builds",)

    def __init__(self, builds: _Builds[E] = _nothing, /) -> None:
        self._builds: Final[_Builds[E]] = builds

    def __and__[O, F, Q](
        self,
        other: Provides[O, F, Q],
    ) -> Provides[R | O, E | F, S | Q]:
        return Provides(_Parts((self._builds, other._builds), fed=False))

    @overload
    def __rshift__[O, F](
        self,
        other: Provides[O, F],
    ) -> Provides[R | O, E | F, S]: ...

    @overload
    def __rshift__[O, F, Rest = Never](
        self,
        other: Provides[O, F, R | Rest],
    ) -> Provides[R | O, E | F, S | Rest]: ...

    def __rshift__[O, F, Rest](
        self,
        other: Provides[O, F, R | Rest],
    ) -> Provides[R | O, E | F, S | Rest]:
        return Provides(_Parts((self._builds, other._builds), fed=True))

    def __contains__(self, tag: type[R]) -> bool:
        return any(provided is tag for provided in self._builds.tags())

    @overload
    def provide[T, F](self, found: Effect[T, F]) -> Effect[T, E | F, S]: ...

    @overload
    def provide[T, F, Rest = Never](
        self,
        found: Effect[T, F, R | Rest],
    ) -> Effect[T, E | F, S | Rest]: ...

    def provide[T, F, Rest](
        self,
        found: Effect[T, F, R | Rest],
    ) -> Effect[T, E | F, S | Rest]:
        built = partial(_built, found=found, builds=self._builds)
        return Effect(
            partial(
                released_after,
                built,
            )
        )


class _Fusing[T, U, F](Protocol):
    def after[E](
        self,
        work: Callable[[], Awaitable[Result[T, E]]],
        /,
    ) -> Callable[[], Awaitable[Result[U, E | F]]]: ...


class _Extending[T, E](Protocol):
    def extended[U, F](
        self,
        step: Callable[[T], Result[U, F] | U],
        /,
    ) -> Callable[[], Awaitable[Result[U, E | F]]]: ...


def _extends[T, E](
    work: Callable[[], Awaitable[Result[T, E]]],
    /,
) -> TypeGuard[_Extending[T, E]]:
    return isinstance(work, Extends)


def _declared[T, U, F, S](
    step: Callable[[T], Effect[U, F, S] | Result[U, F] | U],
    /,
) -> TypeGuard[Callable[[T], Result[U, F] | U]]:
    return isinstance(step, Declared)


def _fuses[T, U, F, S](
    step: Callable[[T], Effect[U, F, S] | Result[U, F] | U],
    /,
) -> TypeGuard[_Fusing[T, U, F]]:
    return isinstance(step, Fuses)


@final
class Effect[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Callable[[], Awaitable[Result[T, E]]], /) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work

    def __await__(self) -> Generator[object, None, Result[T, E]]:
        yield from sleep(0).__await__()
        result = yield from self._work().__await__()
        return result

    def __iter__(self) -> Generator[Effect[T, E, R], None, T]:
        value = Future[T]()
        yield Effect(partial(_kept, self, value=value))
        return value.result()

    @overload
    def __xor__(
        self,
        finish: type[FrozenList[object]],
        /,
    ) -> Effect[FrozenList[T], E, R]: ...

    @overload
    def __xor__[F](self, finish: FindWhere[T, F], /) -> Effect[T, E | F, R]: ...

    @overload
    def __xor__[Out](
        self,
        finish: Reduction[T, Out],
        /,
    ) -> Effect[Out, E, R]: ...

    def __xor__[F](
        self,
        finish: type[object]
        | FindWhere[T, F]
        | Reduction[T, object]
        | Reflected,
        /,
    ) -> NotImplementedType | Effect[object, object, object]:
        match finish:
            case type() if finish is FrozenList:
                reduced: Effect[object, E | F, R] = self >> FrozenList[T]
            case Reduction():
                reduced = self >> FrozenList[T] >> finish.reduced
            case FindWhere():
                reduced = Effect(partial(finish.chosen, self))
            case _:
                return NotImplemented
        return Effect(_scope.scope_work(reduced))

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    ) -> Effect[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], Effect[U, F, S] | Result[U, F] | U],
    ) -> Effect[U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self,
        step: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
        | ReflectedShift,
    ) -> NotImplementedType | Effect[U, E | F, R | S]:
        require_body(step)
        if not callable(step) or takes_settings(step):
            return NotImplemented
        if _fuses(step):
            return Effect(step.after(self._work))
        if _declared(step) and _extends(self._work):
            return Effect(self._work.extended(step))
        following = partial(_next, step)
        return Effect(_Chain(self._work, following))

    @overload
    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], Effect[U, F, S] | Result[U, F]],
    ) -> Effect[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]: ...

    def __or__[U, F, S](
        self,
        handle: Callable[[E], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]:
        recovering = partial(_recovered, _as_step(handle))
        return Effect(_Chain(self._work, recovering))

    def __and__[U, F, S = Never](
        self,
        other: Effect[U, F, S] | Result[U, F],
    ) -> Effect[tuple[T, U], E | F, R | S]:
        return collected((self >> _left, _operand(other) >> _right)) >> _pair

    def on[X](self, kind: type[X]) -> _On[T, E, R, X]:
        return _On(self._work, kind=kind)

    def merged(self) -> Effect[T | E, Never, R]:
        return Effect(_Chain(self._work, _merged))

    def failing_as[F](self, convert: Callable[[E], F]) -> Effect[T, F, R]:
        converting = partial(_failing_as, convert=convert)
        return Effect(_Chain(self._work, converting))

    def on_success[F = Never, S = Never](
        self,
        step: Callable[[T], Effect[object, F, S] | Result[object, F]],
    ) -> Effect[T, E | F, R | S]:
        following = partial(_on_success, step=step)
        return Effect(_Chain(self._work, following))

    def on_failure[F = Never, S = Never](
        self,
        step: Callable[[E], Effect[object, F, S] | Result[object, F]],
    ) -> Effect[T, E | F, R | S]:
        following = partial(_on_failure, step=step)
        return Effect(_Chain(self._work, following))

    def exited(self) -> Effect[Exit[T, E], Never, R]:
        return Effect(partial(_exited, self))

    def limited(self, *, seconds: float) -> Effect[T, E | TimedOut, R]:
        return Effect(partial(_limited, self, seconds=seconds))

    def ensuring[S = Never](
        self,
        cleanup: Effect[object, Never, S],
    ) -> Effect[T, E, R | S]:
        return Effect(partial(_ensured, self, cleanup=cleanup))

    def released[S = Never](
        self,
        *,
        by: Callable[[T, Ending], Effect[object, Never, S]],
    ) -> Effect[T, E, R | S | Scope]:
        return Effect(partial(_released_on_close, self, release=by))

    def forked(self) -> Effect[Fork[T, E], Never, R | Scope]:
        return Effect(partial(_forked, self))

    def traced(
        self,
        name: str,
        /,
        *,
        attributes: Mapping[str, Attribute] = no_attributes,
    ) -> Effect[T, E, R | Tracer]:
        frozen = FrozenOrderedDict.of(attributes)
        return Effect(
            partial(
                _traced,
                self,
                name=name,
                attributes=frozen,
            )
        )


@final
class _On[T, E, R, X]:
    __slots__: Sequence[str] = ("_kind", "_work")

    def __init__(
        self,
        work: Callable[[], Awaitable[Result[T, E]]],
        /,
        *,
        kind: type[X],
    ) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work
        self._kind: Final[type[X]] = kind

    @overload
    def __or__[U, F = Never, S = Never](
        self: _On[T, X, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F]],
    ) -> Effect[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F]],
    ) -> Effect[T | U, F | Rest, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self: _On[T, X, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F | Rest, R | S]: ...

    def __or__[U, F, S, Rest](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F | Rest, R | S]:
        caught = partial(_caught, kind=self._kind, handle=_as_step(handle))
        return Effect(_Chain(self._work, caught))


class Service[S](Protocol):
    @classmethod
    def need(cls) -> Effect[S, Never, Self]:
        return Effect(_bindings.Key[S](tag=cls).requested)

    @classmethod
    def provides(cls, implementation: S) -> Provides[Self]:
        ready = settled(Ok(implementation))
        return cls.built_by(ready)

    @classmethod
    def built_by[E, Rest = Never](
        cls,
        build: Effect[S, E, Scope | Rest],
    ) -> Provides[Self, E, Rest]:
        key = _bindings.Key[S](tag=cls)
        return Provides(_bindings.Build(key=key, build=build))


class ClockPort(Protocol):
    def now(self) -> datetime: ...


@final
class Clock(Service[ClockPort]): ...


class RandomPort(Protocol):
    def random(self) -> float: ...


@final
class Random(Service[RandomPort]): ...


@final
class Environment(Service[Mapping[str, str]]): ...


@final
@record
class Unset:
    name: str


def _read(found: Mapping[str, str], *, name: str) -> Result[str, Unset]:
    return outcome(found.get(name), otherwise=Unset(name=name))


def variable(name: str, /) -> Effect[str, Unset, Environment]:
    return Environment.need() >> partial(_read, name=name)


type Attribute = str | bool | int | float


@final
@record
class Succeeded: ...


@final
@record
class Failed:
    error_type: str


type SpanEnding = Succeeded | Failed | Defect | Cancelled


@final
@record
class Span:
    trace_id: str
    span_id: str
    parent_id: str | None
    name: str
    started_ns: int
    ended_ns: int
    ending: SpanEnding
    attributes: FrozenOrderedDict[str, Attribute]


type TracerPort = Callable[[Span], Effect[None, Never]]


@final
class Tracer(Service[TracerPort]):
    @staticmethod
    async def export(exporter: TracerPort, span: Span) -> None:
        async def send() -> None:
            await finalized(exporter(span))

        match await _awaited(send, catching=Exception):
            case Err(error):
                get_running_loop().call_exception_handler({
                    "message": "Span exporter failed",
                    "exception": error,
                    "span": span,
                })
            case _:
                pass


@final
class _Open:
    __slots__: Sequence[str] = (
        "_attributes",
        "_name",
        "_parent_id",
        "_span_id",
        "_started_ns",
        "_trace_id",
    )

    def __init__(
        self,
        *,
        name: str,
        parent: _Open | None,
        attributes: OrderedMapping[str, Attribute],
    ) -> None:
        self._trace_id: Final[str] = (
            parent.trace_id if parent is not None else token_hex(16)
        )
        self._span_id: Final[str] = token_hex(8)
        self._parent_id: Final[str | None] = (
            parent.span_id if parent is not None else None
        )
        self._name: Final[str] = name
        self._started_ns: Final[int] = time_ns()
        self._attributes: FrozenOrderedDict[str, Attribute] = (
            FrozenOrderedDict.of(attributes)
        )

    @property
    def trace_id(self) -> str:
        return self._trace_id

    @property
    def span_id(self) -> str:
        return self._span_id

    def annotate(self, attributes: OrderedMapping[str, Attribute]) -> None:
        self._attributes |= attributes

    def ended(self, ending: SpanEnding) -> Span:
        return Span(
            trace_id=self._trace_id,
            span_id=self._span_id,
            parent_id=self._parent_id,
            name=self._name,
            started_ns=self._started_ns,
            ended_ns=time_ns(),
            ending=ending,
            attributes=self._attributes | _ending_attributes(ending),
        )


_open_span: Final[ContextVar[_Open | None]] = ContextVar(
    "_open_span", default=None
)


def _ending_attributes(ending: SpanEnding) -> FrozenOrderedDict[str, Attribute]:
    match ending:
        case Succeeded():
            return FrozenOrderedDict()
        case Failed(error_type=error_type):
            return FrozenOrderedDict.of({"error.type": error_type})
        case Defect(exception=exception):
            return FrozenOrderedDict.of({
                "error.type": type(exception).__name__
            })
        case _:
            return FrozenOrderedDict.of({"std.cancelled": True})


def _span_ending(ending: Exit[object, object]) -> SpanEnding:
    match ending:
        case Ok():
            return Succeeded()
        case Err(error):
            return Failed(error_type=type(error).__name__)
        case _:
            return ending


async def _traced[T, E](
    found: Effect[T, E, object],
    *,
    name: str,
    attributes: OrderedMapping[str, Attribute],
) -> Result[T, E]:
    exporter = _bindings.Key[TracerPort](tag=Tracer).found()
    opened = _Open(name=name, parent=_open_span.get(), attributes=attributes)
    try:
        with _open_span.set(opened):
            result = await found
    except BaseException as raised:
        ending = _span_ending(_ending(raised))
        failed = opened.ended(ending)
        await Tracer.export(exporter, failed)
        raise
    ended = opened.ended(_span_ending(result))
    await Tracer.export(exporter, ended)
    return result


def _annotated(
    attributes: OrderedMapping[str, Attribute],
) -> Result[None, Never]:
    if opened := _open_span.get():
        opened.annotate(attributes)
    return Ok(None)


def annotated(
    attributes: Mapping[str, Attribute],
    /,
) -> Effect[None, Never, Tracer]:
    frozen = FrozenOrderedDict.of(attributes)
    return Effect(partial(_annotated, frozen))


def _operand[T, E, R](found: Effect[T, E, R] | Result[T, E]) -> Effect[T, E, R]:
    match found:
        case Effect():
            return found
        case _:
            return settled(found)


def settled[T = Never, E = Never](result: Result[T, E]) -> Effect[T, E]:
    def completed() -> Result[T, E]:
        return result

    return Effect(completed)


async def _provided[T, E](
    found: Awaitable[Result[T, E]],
    *,
    services: _bindings.Services,
) -> Result[T, E]:
    token = _bindings.current.set(_bindings.current.get() | services)
    try:
        return await found
    finally:
        _bindings.current.reset(token)


async def _built_in_turn[E](
    scope: Opened,
    *,
    parts: Sequence[_Builds[E]],
    earlier: _bindings.Services,
    fed: bool,
) -> Result[_bindings.Services, E]:
    match parts:
        case [first, *rest]:
            match await _provided(
                first.services(scope),
                services=earlier if fed else _bindings.empty,
            ):
                case Ok(later):
                    return await _built_in_turn(
                        scope, parts=rest, earlier=earlier | later, fed=fed
                    )
                case failure:
                    return failure
        case _:
            return Ok(earlier)


async def _built[T, E, F](
    scope: Opened,
    *,
    found: Effect[T, F, object],
    builds: _Builds[E],
) -> Result[T, E | F]:
    match await builds.services(scope):
        case Ok(services):
            return await _provided(found, services=services)
        case failure:
            return Err(failure.error)


type Steps[T, E, R = Never] = Generator[
    Effect[object, E, R] | Err[E, object], None, T
]


async def _split_by[T, X: DataclassInstance](
    work: Callable[[], Awaitable[T | X]],
    *,
    kind: type[X],
) -> Result[T, X]:
    found = await work()

    def given() -> T | X:
        return found

    return failing(kind)(given)()


class _Effecting[X](Protocol):
    def __call__[**P, T](
        self,
        work: Callable[P, Awaitable[T | X]],
    ) -> Callable[P, Effect[T, X]]: ...


def _failing_effects[X: DataclassInstance](kind: type[X]) -> _Effecting[X]:
    def decorate[**P, T](
        work: Callable[P, Awaitable[T | X]],
    ) -> Callable[P, Effect[T, X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, X]:
            call = partial(work, *args, **kwargs)
            return Effect(partial(_split_by, call, kind=kind))

        return made

    return decorate


def _effects[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]],
) -> Callable[P, Effect[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E]:
        return Effect(partial(work, *args, **kwargs))

    return made


async def _caught_by[T, E, X: Exception](
    work: Callable[[], Awaitable[Result[T, E] | T]],
    *,
    catching: Catch[X],
) -> Result[T, E | X]:
    match await _awaited(work, catching=catching):
        case Ok(found):
            return outcome(found)
        case failure:
            return Err(failure.error)


class Catching[X](Protocol):
    def __call__[**P, T, E = Never](
        self,
        work: Callable[P, Awaitable[Result[T, E] | T]],
    ) -> Callable[P, Effect[T, E | X]]: ...


def catching[X: Exception](*kinds: type[X]) -> Catching[X]:
    def decorate[**P, T, E = Never](
        work: Callable[P, Awaitable[Result[T, E] | T]],
    ) -> Callable[P, Effect[T, E | X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E | X]:
            call = partial(work, *args, **kwargs)
            return Effect(partial(_caught_by, call, catching=kinds))

        return made

    return decorate


@overload
def effect[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]],
    /,
) -> Callable[P, Effect[T, E]]: ...


@overload
def effect[X: DataclassInstance](*, failing: type[X]) -> _Effecting[X]: ...


def effect[**P, T, E, X: DataclassInstance](
    work: Callable[P, Awaitable[Result[T, E]]] | None = None,
    /,
    *,
    failing: type[X] | None = None,
) -> object:
    if failing is not None:
        return _failing_effects(failing)
    return _effects(work) if work is not None else _effects


def _running[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> TypeIs[Effect[T, E, object]]:
    return isinstance(found, Effect)


def _awaitable[U, F](
    found: Effect[U, F, object] | Result[U, F] | U,
) -> Awaitable[Result[U, F]]:
    if _running(found):
        return found
    return outcome(found)


def _applied[A, U, F](
    given: A,
    *,
    step: Callable[[A], Effect[U, F, object] | Result[U, F] | U],
) -> Awaitable[Result[U, F]]:
    placed = placed_call(given, step=step)
    if placed is not None:
        return _settled_after(placed)
    return _awaitable(step(given))


async def _settled_after[U, F](
    placed: Awaitable[Effect[U, F, object] | Result[U, F] | U],
) -> Result[U, F]:
    return await _awaitable(await placed)


def _applying[A, U, F](
    given: A,
    *,
    step: Callable[[A], Effect[U, F, object] | Result[U, F] | U],
) -> Effect[U, F]:
    return Effect(partial(_applied, given, step=step))


def _constant[T](value: T) -> Callable[[object], T]:
    def constant(_: object) -> T:
        return value

    return constant


def _as_step[A, U, F, S](
    step: Callable[[A], Effect[U, F, S] | Result[U, F] | U]
    | Effect[U, F, S]
    | Result[U, F],
) -> Callable[[A], Effect[U, F, S] | Result[U, F] | U]:
    match step:
        case Effect() | Ok() | Err():
            return _constant(step)
        case _:
            return step


def _next[T, U, E, F](
    step: Callable[[T], Effect[U, F, object] | Result[U, F] | U],
    first: Result[T, E],
    /,
) -> Awaitable[Result[U, E | F]]:
    match first:
        case Ok(value):
            return _applied(value, step=step)
        case failure:
            return Err(failure.error)


def _recovered[T, U, E, F](
    handle: Callable[[E], Effect[U, F, object] | Result[U, F] | U],
    first: Result[T, E],
    /,
) -> Awaitable[Result[T | U, F]]:
    match first:
        case Err(error):
            return _applied(error, step=handle)
        case success:
            return Ok(success.value)


type _Pending = Awaitable[_Pending | None]


class _Fed[T, E](Protocol):
    def set_result(self, result: Result[T, E], /) -> _Pending | None: ...


async def _delivered[T, E](
    awaiting: Awaitable[Result[T, E]],
    to: _Fed[T, E],
    /,
) -> _Pending | None:
    return to.set_result(await awaiting)


@final
class _Begun:
    __slots__: Sequence[str] = ("first",)

    def __init__(self, first: _Pending, /) -> None:
        self.first: Final[_Pending] = first


@final
class _Then[T, E, U, F]:
    __slots__: Sequence[str] = ("_link", "_to")

    def __init__(self, link: _Chain[T, E, U, F], to: _Fed[U, F], /) -> None:
        self._link: Final[_Chain[T, E, U, F]] = link
        self._to: Final[_Fed[U, F]] = to

    async def set_result(self, result: Result[T, E], /) -> _Pending | None:
        await check_cancellation()
        return self._to.set_result(await self._link.follow(result))

    def earlier(self) -> _Then[object, object, T, E] | _Begun:
        previous = self._link.previous
        if _chained(previous):
            return _Then(previous, self)
        earlier = previous()
        return _Begun(_delivered(earlier, self))


@final
class _Chain[T, E, U, F]:
    __slots__: Sequence[str] = ("follow", "previous")

    def __init__(
        self,
        previous: Callable[[], Awaitable[Result[T, E]]],
        follow: Callable[[Result[T, E]], Awaitable[Result[U, F]]],
        /,
    ) -> None:
        self.previous: Final[Callable[[], Awaitable[Result[T, E]]]] = previous
        self.follow: Final[
            Callable[[Result[T, E]], Awaitable[Result[U, F]]]
        ] = follow

    async def __call__(self) -> Result[U, F]:
        ended: Future[Result[U, F]] = get_running_loop().create_future()
        pending: _Pending | None = self.started(ended)
        while (pending := await pending) is not None:
            ...
        return ended.result()

    def started(self, ended: _Fed[U, F], /) -> _Pending:
        walked = _Then(self, ended)
        while not isinstance(walked := walked.earlier(), _Begun):
            ...
        return walked.first


def _chained[T, E](
    work: Callable[[], Awaitable[Result[T, E]]],
) -> TypeIs[_Chain[object, object, T, E]]:
    return isinstance(work, _Chain)


def _merged[T, E](first: Result[T, E]) -> Ok[T | E]:
    return first.merged()


async def _caught[T, U, X, F, Rest](
    first: Result[T, X | Rest],
    *,
    kind: type[X],
    handle: Callable[[X], Effect[U, F, object] | Result[U, F] | U],
) -> Result[T | U, F | Rest]:
    match first:
        case Ok(value):
            return Ok(value)
        case failure:
            match Err(failure.error).on(kind) | partial(_applying, step=handle):
                case Ok(handled):
                    return await handled
                case uncaught:
                    return Err(uncaught.error)


async def _exited[T, E](found: Effect[T, E, object]) -> Ok[Exit[T, E]]:
    match await _awaited(
        partial(ran, found), catching=(Exception, CancelledError)
    ):
        case Ok(result):
            return Ok(result)
        case Err(CancelledError() as cancelled):
            task = current_task()
            if task is not None and task.cancelling():
                raise cancelled
            return Ok(Cancelled())
        case failure:
            return Ok(Defect(exception=failure.error))


async def _failing_as[T, E, F](
    first: Result[T, E],
    *,
    convert: Callable[[E], F],
) -> Result[T, F]:
    match first:
        case Err(error):
            converted: Result[F, Never] = await _applied(error, step=convert)
            return Err(converted.merged().value)
        case success:
            return Ok(success.value)


async def _on_success[T, E, F](
    first: Result[T, E],
    *,
    step: Callable[[T], Effect[object, F, object] | Result[object, F]],
) -> Result[T, E | F]:
    match first:
        case Ok(value):
            seen = await _applied(value, step=step)
            return first.on_success(_constant(seen))
        case failure:
            return failure


async def _on_failure[T, E, F](
    first: Result[T, E],
    *,
    step: Callable[[E], Effect[object, F, object] | Result[object, F]],
) -> Result[T, E | F]:
    match first:
        case Err(error):
            seen = await _applied(error, step=step)
            return first.on_failure(_constant(seen))
        case success:
            return success


async def _awaited[T, X: BaseException](
    work: Callable[[], Awaitable[T]],
    *,
    catching: Catch[X],
) -> Result[T, X]:
    try:
        return Ok(await work())
    except catching as error:
        return Err(error)


def collected[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
    spaced: float = 0,
) -> Effect[FrozenList[T], E, R]:
    works = FrozenList.of(found)
    limit = _batch.bounded(at_once)
    return Effect(
        partial(
            _batch.collected,
            works,
            at_once=limit,
            spaced=spaced,
        )
    )


def partitioned[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
    spaced: float = 0,
) -> Effect[Partition[T, E], Never, R]:
    works = FrozenList.of(found)
    limit = _batch.bounded(at_once)
    return Effect(
        partial(
            _batch.partitioned,
            works,
            at_once=limit,
            spaced=spaced,
        )
    )


@final
@record
class _Left[T]:
    value: T


@final
@record
class _Right[U]:
    value: U


def _left[T](value: T) -> _Left[T]:
    return _Left(value=value)


def _right[U](value: U) -> _Right[U]:
    return _Right(value=value)


def _pair[T, U](values: Sequence[_Left[T] | _Right[U]]) -> tuple[T, U]:
    return (
        next(found.value for found in values if isinstance(found, _Left)),
        next(found.value for found in values if isinstance(found, _Right)),
    )


async def _kept[T, E](
    found: Effect[T, E, object],
    *,
    value: Future[T],
) -> Result[T, E]:
    result = await found
    match result:
        case Ok():
            value.set_result(result.value)
        case _:
            pass
    return result


def _finishing[T, E](
    steps: Steps[T, E, object],
    *,
    value: Future[T],
) -> Generator[Effect[object, E, object] | Err[E, object]]:
    value.set_result((yield from steps))


async def _done[T, E](steps: Callable[[], Steps[T, E, object]]) -> Result[T, E]:
    value = Future[T]()
    running = _finishing(steps(), value=value)
    with _unwinding(running):
        for step in running:
            match await step:
                case Err(error):
                    running.close()
                    return Err(error)
                case _:
                    pass
    return Ok(value.result())


@contextmanager
def _unwinding(running: Generator[object]) -> Generator[None]:
    try:
        yield
    except BaseException as raised:
        _thrown(running, raised)
        raise


def _thrown(running: Generator[object], raised: BaseException) -> None:
    with closing(running), suppress(StopIteration):
        _ = running.throw(raised)


def do[**P, T, E, R = Never](
    steps: Callable[P, Steps[T, E, R]],
) -> Callable[P, Effect[T, E, R]]:
    @wraps(steps)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E, R]:
        call = partial(steps, *args, **kwargs)
        return Effect(partial(_done, call))

    return made


async def _limited[T, E](
    found: Effect[T, E, object],
    *,
    seconds: float,
) -> Result[T, E | TimedOut]:
    return await before_deadline(
        found, seconds=seconds, otherwise=Err(TimedOut(seconds=seconds))
    )


async def _ensured[T, E](
    found: Effect[T, E, object],
    *,
    cleanup: Effect[object, Never, object],
) -> Result[T, E]:
    try:
        return await found
    finally:
        await finalized(cleanup)


@final
class Scope: ...


def _ending(raised: BaseException | None) -> Ending:
    match raised:
        case None:
            return Ok(None)
        case CancelledError():
            return Cancelled()
        case FailedError(error=error):
            return Err(error)
        case _:
            return Defect(exception=raised)


@final
@stateful
class _Release:
    release: Callable[[Ending], Effect[object, Never, object]]
    services: _bindings.Services

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(
        self,
        _kind: type[BaseException] | None,
        raised: BaseException | None,
        _trace: TracebackType | None,
    ) -> None:
        released = self.release(_ending(raised))
        _ = await _provided(released, services=self.services)


async def _released_on_close[T, E](
    found: Effect[T, E, object],
    *,
    release: Callable[[T, Ending], Effect[object, Never, object]],
) -> Result[T, E]:
    result = await found
    match result:
        case Ok(value):
            _ = await current_scope.get().releases.enter_async_context(
                _Release(
                    release=partial(release, value),
                    services=_bindings.current.get(),
                )
            )
        case _:
            pass
    return result


async def _entered[A](
    manager: Callable[
        [], AbstractAsyncContextManager[A] | AbstractContextManager[A]
    ],
) -> A:
    releases = current_scope.get().releases
    match manager():
        case AbstractAsyncContextManager() as opened:
            return await releases.enter_async_context(opened)
        case opened:
            return releases.enter_context(opened)


def entered[A, X: Exception](
    manager: Callable[
        [], AbstractAsyncContextManager[A] | AbstractContextManager[A]
    ],
    *,
    catching: Catch[X],
) -> Effect[A, X, Scope]:
    entering = partial(_entered, manager)
    return Effect(partial(_awaited, entering, catching=catching))


@final
class Fork[T, E]:
    __slots__: Sequence[str] = ("_task",)

    def __init__(self, task: TaskHandle[Result[T, E]], /) -> None:
        self._task: Final = task

    def joined(self) -> Effect[T, E | Cancelled]:
        return Effect(partial(_joined_fork, self._task))

    def interrupted(self) -> Effect[None]:
        return Effect(partial(_interrupted, self._task))


async def _joined_fork[T, E](
    task: TaskHandle[Result[T, E]],
) -> Result[T, E | Cancelled]:
    try:
        return await task
    except TaskCancelled:
        return Err(Cancelled())


async def _interrupted(task: TaskHandle[object]) -> Result[None, Never]:
    task.cancel()
    await finalized(task.wait())
    return Ok(None)


def _forked[T, E](found: Effect[T, E, object]) -> Result[Fork[T, E], Never]:
    work = Effect(_scope.scope_work(found))
    started = current_scope.get().forks.start_soon(ran, work)
    return Ok(Fork(started))
