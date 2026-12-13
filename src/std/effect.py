from asyncio import (
    FIRST_COMPLETED,
    CancelledError,
    Event,
    Future,
    TaskGroup,
    as_completed,
    current_task,
    sleep,
    timeout,
    to_thread,
    wait,
)
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from contextvars import Context, ContextVar
from functools import partial, wraps
from itertools import accumulate, chain, repeat, takewhile
from operator import attrgetter
from secrets import token_hex
from time import time_ns
from typing import Final, Never, Protocol, Self, TypeIs, final, overload
lazy from asyncio import Task
lazy from collections.abc import (
    AsyncGenerator,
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

lazy from _typeshed import DataclassInstance

import std.result
from std._scope import (
    FailedError,
    Opened,
    StartGate,
    current_scope,
    first_crash,
    no_attributes,
    passed,
    ran,
    released_after,
    start_gate,
    within,
)
from std.collections import FrozenList, FrozenOrderedDict, OrderedMapping
from std.record import record
from std.result import Defect, Err, Ok, Partition, Result, failing, outcome
from std.schedule import RandomPort, Schedule


@final
@record
class TimedOut:
    seconds: float


@final
@record
class Cancelled: ...


type Exit[T, E] = Result[T, E] | Defect | Cancelled
type Ending = Exit[None, object]
type Catch[X] = type[X] | Sequence[type[X]]


@final
class _Provided[A]:
    __slots__: Sequence[str] = ("_implementation", "_tag")

    def __init__(self, *, tag: type, implementation: A) -> None:
        self._tag: Final[type] = tag
        self._implementation: Final[A] = implementation

    @property
    def tag(self) -> type:
        return self._tag

    @property
    def implementation(self) -> A:
        return self._implementation


type _Services = FrozenOrderedDict[type, _Provided[object]]


@final
class _Build[E]:
    __slots__: Sequence[str] = ("_build", "_tag")

    def __init__(self, *, tag: type, build: Effect[object, E, object]) -> None:
        self._tag: Final[type] = tag
        self._build: Final[Effect[object, E, object]] = build

    def tags(self) -> Iterator[type]:
        yield self._tag

    async def services(self, scope: Opened) -> Result[_Services, E]:
        return await within(scope, found=self._build) >> partial(
            _serving, tag=self._tag
        )


@final
class _Parts[E]:
    __slots__: Sequence[str] = ("_fed", "_parts")

    def __init__(self, parts: Sequence[_Builds[E]], /, *, fed: bool) -> None:
        self._parts: Final[Sequence[_Builds[E]]] = parts
        self._fed: Final = fed

    def tags(self) -> Iterator[type]:
        return chain.from_iterable(part.tags() for part in self._parts)

    async def services(self, scope: Opened) -> Result[_Services, E]:
        return await _built_in_turn(
            scope, parts=self._parts, earlier=_no_services, fed=self._fed
        )


type _Builds[E] = _Build[E] | _Parts[E]
_nothing: Final[_Parts[Never]] = _Parts((), fed=False)


@final
class Provides[R, E = Never, S = Never]:
    __slots__: Sequence[str] = ("_builds",)

    def __init__(self, builds: _Builds[E] = _nothing, /) -> None:
        self._builds: Final[_Builds[E]] = builds

    def __and__[O, F, Q](
        self, other: Provides[O, F, Q]
    ) -> Provides[R | O, E | F, S | Q]:
        return Provides(_Parts((self._builds, other._builds), fed=False))

    @overload
    def __rshift__[O, F](
        self, other: Provides[O, F]
    ) -> Provides[R | O, E | F, S]: ...

    @overload
    def __rshift__[O, F, Rest = Never](
        self, other: Provides[O, F, R | Rest]
    ) -> Provides[R | O, E | F, S | Rest]: ...

    def __rshift__[O, F, Rest](
        self, other: Provides[O, F, R | Rest]
    ) -> Provides[R | O, E | F, S | Rest]:
        return Provides(_Parts((self._builds, other._builds), fed=True))

    def __contains__(self, tag: type[R]) -> bool:
        return any(provided is tag for provided in self._builds.tags())

    @overload
    def provide[T, F](self, found: Effect[T, F]) -> Effect[T, E | F, S]: ...

    @overload
    def provide[T, F, Rest = Never](
        self, found: Effect[T, F, R | Rest]
    ) -> Effect[T, E | F, S | Rest]: ...

    def provide[T, F, Rest](
        self, found: Effect[T, F, R | Rest]
    ) -> Effect[T, E | F, S | Rest]:
        return Effect(
            partial(
                released_after,
                partial(_built, found=found, builds=self._builds),
            )
        )


@final
class Effect[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Callable[[], Awaitable[Result[T, E]]], /) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work

    def __await__(self) -> Generator[object, None, Result[T, E]]:
        return self._work().__await__()

    def __iter__(self) -> Generator[Effect[T, E, R], None, T]:
        value = Future[T]()
        yield Effect(partial(_kept, self, value=value))
        return value.result()

    @overload
    def __rshift__[U, F = Never, S = Never](
        self, step: Callable[[T], Effect[U, F, S] | Result[U, F]]
    ) -> Effect[U, E | F, R | S]: ...

    @overload
    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], Result[U, F] | U] | Effect[U, F, S] | Result[U, F],
    ) -> Effect[U, E | F, R | S]: ...

    def __rshift__[U, F, S](
        self,
        step: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[U, E | F, R | S]:
        return Effect(_chain(self._work).followed(partial(_next, step=step)))

    @overload
    def __or__[U, F = Never, S = Never](
        self, handle: Callable[[E], Effect[U, F, S] | Result[U, F]]
    ) -> Effect[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]: ...

    def __or__[U, F, S](
        self,
        handle: Callable[[E], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]:
        return Effect(
            _chain(self._work).followed(partial(_recovered, handle=handle))
        )

    def __and__[U, F, S = Never](
        self, other: Effect[U, F, S] | Result[U, F]
    ) -> Effect[tuple[T, U], E | F, R | S]:
        return collected((self >> _left, _operand(other) >> _right)) >> _pair

    def __xor__[U, F, S = Never](
        self, other: Effect[U, F, S] | Result[U, F]
    ) -> Effect[T | U, E | F, R | S]:
        return Effect(partial(_raced, self, other=_operand(other)))

    def on[X](self, kind: type[X]) -> _On[T, E, R, X]:
        return _On(self, kind=kind)

    def merged(self) -> Effect[T | E, Never, R]:
        return Effect(partial(_merged, self))

    def failing_as[F](self, convert: Callable[[E], F]) -> Effect[T, F, R]:
        return Effect(partial(_failing_as, self, convert=convert))

    def on_success[F = Never, S = Never](
        self, step: Callable[[T], Effect[object, F, S] | Result[object, F]]
    ) -> Effect[T, E | F, R | S]:
        return Effect(partial(_on_success, self, step=step))

    def on_failure[F = Never, S = Never](
        self, step: Callable[[E], Effect[object, F, S] | Result[object, F]]
    ) -> Effect[T, E | F, R | S]:
        return Effect(partial(_on_failure, self, step=step))

    def exited(self) -> Effect[Exit[T, E], Never, R]:
        return Effect(partial(_exited, self))

    def retried(
        self, schedule: Schedule, /, *, on: type[object] = object
    ) -> Effect[T, E, R | Random]:
        again = partial(_failed_with, kind=on)
        return Effect(partial(_rerun, self, schedule=schedule, again=again))

    def repeated(
        self, schedule: Schedule, /, *, until: Callable[[T], bool] | None = None
    ) -> Effect[T, E, R | Random]:
        again = partial(_unmet, until=until)
        return Effect(partial(_rerun, self, schedule=schedule, again=again))

    def limited(self, *, seconds: float) -> Effect[T, E | TimedOut, R]:
        return Effect(partial(_limited, self, seconds=seconds))

    def ensuring[S = Never](
        self, cleanup: Effect[object, Never, S]
    ) -> Effect[T, E, R | S]:
        return Effect(partial(_ensured, self, cleanup=cleanup))

    def released[S = Never](
        self, *, by: Callable[[T, Ending], Effect[object, Never, S]]
    ) -> Effect[T, E, R | S | Scope]:
        return Effect(partial(_acquired, self, release=by))

    def forked(self) -> Effect[Fork[T, E], Never, R | Scope]:
        return Effect(partial(_forked, self))

    def traced(
        self,
        name: str,
        /,
        *,
        attributes: Mapping[str, Attribute] = no_attributes,
    ) -> Effect[T, E, R | Tracer]:
        return Effect(
            partial(
                _traced,
                self,
                name=name,
                attributes=FrozenOrderedDict.of(attributes),
            )
        )


@final
class _On[T, E, R, X]:
    __slots__: Sequence[str] = ("_found", "_kind")

    def __init__(self, found: Effect[T, E, R], /, *, kind: type[X]) -> None:
        self._found: Final[Effect[T, E, R]] = found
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
        handle: Callable[[X], Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]: ...

    @overload
    def __or__[U, F = Never, S = Never, Rest = Never](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F | Rest, R | S]: ...

    def __or__[U, F, S, Rest](
        self: _On[T, X | Rest, R, X],
        handle: Callable[[X], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F | Rest, R | S]:
        return Effect(
            partial(_caught, self._found, kind=self._kind, handle=handle)
        )


_no_services: Final[_Services] = FrozenOrderedDict()
_provided_services: Final[ContextVar[_Services]] = ContextVar(
    "_provided_services", default=_no_services
)


def _serves[A](
    found: _Provided[object], *, tag: type[Service[A]]
) -> TypeIs[_Provided[A]]:
    return found.tag is tag


def _found[A](tag: type[Service[A]]) -> A:
    services = _provided_services.get()
    match services.get(tag):
        case _Provided() as found if _serves(found, tag=tag):
            return found.implementation
        case _:
            raise LookupError(tag)


async def _needed[A](tag: type[Service[A]]) -> Result[A, Never]:
    return await sleep(0, Ok(_found(tag)))


class Service[S](Protocol):
    @classmethod
    def need(cls) -> Effect[S, Never, Self]:
        return Effect(partial(_needed, cls))

    @classmethod
    def provides(cls, implementation: S) -> Provides[Self]:
        return Provides(
            _Build(tag=cls, build=Effect(partial(_given, Ok(implementation))))
        )

    @classmethod
    def built_by[E, Rest = Never](
        cls, build: Effect[S, E, Scope | Rest]
    ) -> Provides[Self, E, Rest]:
        return Provides(_Build(tag=cls, build=build))


class ClockPort(Protocol):
    def now(self) -> datetime: ...


@final
class Clock(Service[ClockPort]): ...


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


@final
@record
class Crashed:
    exception: BaseException


type SpanEnding = Succeeded | Failed | Crashed | Cancelled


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


type TracerPort = Callable[[Span], None]


@final
class Tracer(Service[TracerPort]): ...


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
        case Crashed(exception=exception):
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
        case Defect(exception=exception):
            return Crashed(exception=exception)
        case _:
            return ending


async def _traced[T, E](
    found: Effect[T, E, object],
    *,
    name: str,
    attributes: OrderedMapping[str, Attribute],
) -> Result[T, E]:
    exporter = _found(Tracer)
    opened = _Open(name=name, parent=_open_span.get(), attributes=attributes)
    token = _open_span.set(opened)
    try:
        result = await found
    except BaseException as raised:
        exporter(opened.ended(_span_ending(_ending(raised))))
        raise
    finally:
        _open_span.reset(token)
    exporter(opened.ended(_span_ending(result)))
    return result


async def _annotated(
    attributes: OrderedMapping[str, Attribute],
) -> Result[None, Never]:
    if opened := _open_span.get():
        opened.annotate(attributes)
    return await sleep(0, Ok(None))


def annotated(
    attributes: Mapping[str, Attribute], /
) -> Effect[None, Never, Tracer]:
    return Effect(partial(_annotated, FrozenOrderedDict.of(attributes)))


async def _given[T, E](result: Result[T, E]) -> Result[T, E]:
    return await sleep(0, result)


def _operand[T, E, R](found: Effect[T, E, R] | Result[T, E]) -> Effect[T, E, R]:
    match found:
        case Effect():
            return found
        case _:
            return settled(found)


def settled[T = Never, E = Never](result: Result[T, E]) -> Effect[T, E]:
    return Effect(partial(_given, result))


async def _provided[T, E](
    found: Awaitable[Result[T, E]], *, services: _Services
) -> Result[T, E]:
    token = _provided_services.set(_provided_services.get() | services)
    try:
        return await found
    finally:
        _provided_services.reset(token)


def _serving(implementation: object, *, tag: type) -> _Services:
    return FrozenOrderedDict.of({
        tag: _Provided(tag=tag, implementation=implementation)
    })


async def _built_in_turn[E](
    scope: Opened, *, parts: Sequence[_Builds[E]], earlier: _Services, fed: bool
) -> Result[_Services, E]:
    match parts:
        case [first, *rest]:
            match await _provided(
                first.services(scope), services=earlier if fed else _no_services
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
    scope: Opened, *, found: Effect[T, F, object], builds: _Builds[E]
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
    work: Callable[[], Awaitable[T | X]], *, kind: type[X]
) -> Result[T, X]:
    found = await work()

    def given() -> T | X:
        return found

    return failing(kind)(given)()


class _Effecting[X](Protocol):
    def __call__[**P, T](
        self, work: Callable[P, Awaitable[T | X]]
    ) -> Callable[P, Effect[T, X]]: ...


def _failing_effects[X: DataclassInstance](kind: type[X]) -> _Effecting[X]:
    def decorate[**P, T](
        work: Callable[P, Awaitable[T | X]],
    ) -> Callable[P, Effect[T, X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, X]:
            return Effect(
                partial(_split_by, partial(work, *args, **kwargs), kind=kind)
            )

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
    work: Callable[[], Awaitable[Result[T, E] | T]], *, catching: Catch[X]
) -> Result[T, E | X]:
    return (await _awaited(work, catching=catching)) >> outcome


class _Catching[X](Protocol):
    def __call__[**P, T, E = Never](
        self, work: Callable[P, Awaitable[Result[T, E] | T]]
    ) -> Callable[P, Effect[T, E | X]]: ...


def _catching_effects[X: Exception](catching: Catch[X]) -> _Catching[X]:
    def decorate[**P, T, E = Never](
        work: Callable[P, Awaitable[Result[T, E] | T]],
    ) -> Callable[P, Effect[T, E | X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E | X]:
            return Effect(
                partial(
                    _caught_by,
                    partial(work, *args, **kwargs),
                    catching=catching,
                )
            )

        return made

    return decorate


@overload
def effect[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]], /
) -> Callable[P, Effect[T, E]]: ...


@overload
def effect[X: DataclassInstance](*, failing: type[X]) -> _Effecting[X]: ...


@overload
def effect[X: Exception](*, catching: Catch[X]) -> _Catching[X]: ...


def effect[**P, T, E, X: DataclassInstance, C: Exception](
    work: Callable[P, Awaitable[Result[T, E]]] | None = None,
    /,
    *,
    failing: type[X] | None = None,
    catching: Catch[C] | None = None,
) -> object:
    if failing is not None:
        return _failing_effects(failing)
    if catching is not None:
        return _catching_effects(catching)
    if work is not None:
        return _effects(work)
    return _effects


def _running[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> TypeIs[Effect[T, E, object]]:
    return isinstance(found, Effect)


def _resolved[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> Awaitable[Result[T, E]]:
    if _running(found):
        return found
    return outcome(found)


def _applied[A, U, F](
    given: A,
    *,
    step: Callable[[A], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Awaitable[Result[U, F]]:
    match step:
        case Effect() | Ok() | Err() as following:
            return following
        case _:
            return _resolved(step(given))


def _next[T, U, E, F](
    first: Result[T, E],
    *,
    step: Callable[[T], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Awaitable[Result[U, E | F]]:
    match first:
        case Ok(value):
            return _applied(value, step=step)
        case failure:
            return Err(failure.error)


def _recovered[T, U, E, F](
    first: Result[T, E],
    *,
    handle: Callable[[E], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Awaitable[Result[T | U, F]]:
    match first:
        case Err(error):
            return _applied(error, step=handle)
        case success:
            return Ok(success.value)


class _Stage(Protocol):
    @property
    def previous(self) -> _Stage | None: ...

    async def advanced(self, results: Context) -> None: ...


@final
class _Started[T, E]:
    __slots__: Sequence[str] = ("_ended", "_work")

    def __init__(
        self,
        work: Callable[[], Awaitable[Result[T, E]]],
        /,
        *,
        ended: ContextVar[Result[T, E]],
    ) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work
        self._ended: Final[ContextVar[Result[T, E]]] = ended

    @property
    def previous(self) -> None:
        return None

    @property
    def ended(self) -> ContextVar[Result[T, E]]:
        return self._ended

    async def advanced(self, results: Context) -> None:
        _ = results.run(self._ended.set, await self._work())


@final
class _Followed[T, E, U, F]:
    __slots__: Sequence[str] = ("_ended", "_follow", "_given", "_previous")

    def __init__(
        self,
        previous: _Stage,
        /,
        *,
        given: ContextVar[Result[T, E]],
        follow: Callable[[Result[T, E]], Awaitable[Result[U, F]]],
        ended: ContextVar[Result[U, F]],
    ) -> None:
        self._previous: Final[_Stage] = previous
        self._given: Final[ContextVar[Result[T, E]]] = given
        self._follow: Final[
            Callable[[Result[T, E]], Awaitable[Result[U, F]]]
        ] = follow
        self._ended: Final[ContextVar[Result[U, F]]] = ended

    @property
    def previous(self) -> _Stage:
        return self._previous

    @property
    def ended(self) -> ContextVar[Result[U, F]]:
        return self._ended

    async def advanced(self, results: Context) -> None:
        followed = await self._follow(results.run(self._given.get))
        _ = results.run(self._ended.set, followed)


def _earlier(stage: _Stage | None, _: None) -> _Stage | None:
    match stage:
        case None:
            return None
        case _:
            return stage.previous


def _present(stage: _Stage | None) -> TypeIs[_Stage]:
    return stage is not None


def _stages_up_to(last: _Stage) -> Sequence[_Stage]:
    walked = takewhile(
        _present, accumulate(repeat(None), _earlier, initial=last)
    )
    return FrozenList(stage for stage in walked if _present(stage))[::-1]


@final
class _Chain[T, E]:
    __slots__: Sequence[str] = ("_ended", "_last")

    def __init__(
        self, last: _Stage, /, *, ended: ContextVar[Result[T, E]]
    ) -> None:
        self._last: Final[_Stage] = last
        self._ended: Final[ContextVar[Result[T, E]]] = ended

    async def __call__(self) -> Result[T, E]:
        results = Context()
        for stage in _stages_up_to(self._last):
            await stage.advanced(results)
        return results.run(self._ended.get)

    def followed[U, F](
        self, follow: Callable[[Result[T, E]], Awaitable[Result[U, F]]]
    ) -> _Chain[U, F]:
        last = _Followed(
            self._last,
            given=self._ended,
            follow=follow,
            ended=ContextVar("ended"),
        )
        return _Chain(last, ended=last.ended)


def _chained[T, E](
    work: Callable[[], Awaitable[Result[T, E]]],
) -> TypeIs[_Chain[T, E]]:
    return isinstance(work, _Chain)


def _chain[T, E](work: Callable[[], Awaitable[Result[T, E]]]) -> _Chain[T, E]:
    if _chained(work):
        return work
    first = _Started(work, ended=ContextVar("ended"))
    return _Chain(first, ended=first.ended)


async def _merged[T, E](found: Effect[T, E, object]) -> Ok[T | E]:
    return (await found).merged()


async def _handled[X, U, F](
    caught: X,
    *,
    handle: Callable[[X], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Result[U, F]:
    return await _applied(caught, step=handle)


async def _handled_if_caught[U, F, Rest](
    split: Result[Awaitable[Result[U, F]], Rest],
) -> Result[U, F | Rest]:
    match split:
        case Ok(handled):
            return await handled
        case uncaught:
            return Err(uncaught.error)


async def _caught[T, U, X, F, Rest](
    first: Effect[T, X | Rest, object],
    *,
    kind: type[X],
    handle: Callable[[X], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Result[T | U, F | Rest]:
    match await first:
        case Ok(value):
            return Ok(value)
        case failure:
            return await _handled_if_caught(
                Err(failure.error).on(kind) | partial(_handled, handle=handle)
            )


def _cancelled_from_outside() -> bool:
    match current_task():
        case None:
            return True
        case task:
            return task.cancelling() == 0


@final
class _Exiting[T, E]:
    __slots__: Sequence[str] = ("ended",)

    def __init__(self, *, ended: Future[Exit[T, E]]) -> None:
        self.ended: Final = ended

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(
        self,
        _kind: type[BaseException] | None,
        raised: BaseException | None,
        _trace: TracebackType | None,
    ) -> bool:
        match raised:
            case CancelledError() if _cancelled_from_outside():
                self.ended.set_result(Cancelled())
                return True
            case Exception():
                self.ended.set_result(Defect(exception=raised))
                return True
            case _:
                return False


async def _exited[T, E](found: Effect[T, E, object]) -> Ok[Exit[T, E]]:
    ended = Future[Exit[T, E]]()
    async with _Exiting(ended=ended):
        ended.set_result(await found)
    return Ok(ended.result())


async def _failing_as[T, E, F](
    first: Effect[T, E, object], *, convert: Callable[[E], F]
) -> Result[T, F]:
    return (await first).failing_as(convert)


async def _on_success[T, E, F](
    first: Effect[T, E, object],
    *,
    step: Callable[[T], Effect[object, F, object] | Result[object, F]],
) -> Result[T, E | F]:
    match result := await first:
        case Ok(value):
            seen = await _resolved(step(value))
            return result.on_success(lambda _: seen)
        case failure:
            return failure


async def _on_failure[T, E, F](
    first: Effect[T, E, object],
    *,
    step: Callable[[E], Effect[object, F, object] | Result[object, F]],
) -> Result[T, E | F]:
    match result := await first:
        case Err(error):
            seen = await _resolved(step(error))
            return result.on_failure(lambda _: seen)
        case success:
            return success


async def _threaded[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X]
) -> Result[T, E | X]:
    return await _caught_by(partial(to_thread, work), catching=catching)


@overload
def threaded[T, E = Never](
    work: Callable[[], Result[T, E] | T],
) -> Effect[T, E]: ...


@overload
def threaded[T, X: Exception, E = Never](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X]
) -> Effect[T, E | X]: ...


def threaded[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catching: Catch[X] = ()
) -> Effect[T, E | X]:
    return Effect(partial(_threaded, work, catching=catching))


def _kinds[X](catching: Catch[X]) -> tuple[type[X], ...]:
    return tuple(catching) if isinstance(catching, Sequence) else (catching,)


async def _awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catching: Catch[X]
) -> Result[T, X]:
    listed = _kinds(catching)
    try:
        return Ok(await work())
    except listed as error:
        return Err(error)


def _failed[T, E](found: Result[T, E]) -> TypeIs[Err[E, T]]:
    return isinstance(found, Err)


def _kept_on(_: Result[object, object]) -> bool:
    return False


type _Numbered[T, E] = tuple[int, Effect[T, E, object] | Result[T, E]]


@final
@record
class _Done[T, E]:
    index: int
    result: Result[T, E]


async def _worked[T, E](
    queued: Iterator[_Numbered[T, E]],
    *,
    gate: StartGate,
    stops: Callable[[Result[T, E]], bool],
) -> AsyncGenerator[_Done[T, E]]:
    for index, item in queued:
        await passed(gate)
        yield _Done(index=index, result=(result := await item))
        if stops(result):
            return


async def _worker[T, E](
    queued: Iterator[_Numbered[T, E]],
    *,
    gate: StartGate,
    stops: Callable[[Result[T, E]], bool],
) -> FrozenList[_Done[T, E]]:
    return FrozenList([
        done async for done in _worked(queued, gate=gate, stops=stops)
    ])


async def _stopped[T, E](
    workers: Sequence[Task[FrozenList[_Done[T, E]]]],
    *,
    stops: Callable[[Result[T, E]], bool],
) -> None:
    async for worker in as_completed(workers):
        if any(stops(done.result) for done in worker.result()):
            for each in workers:
                _ = each.cancel()
            return


async def _together[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    at_once: int,
    gate: StartGate,
    stops: Callable[[Result[T, E]], bool],
) -> Sequence[Task[FrozenList[_Done[T, E]]]] | BaseException:
    queued = enumerate(found)
    try:
        async with TaskGroup() as group:
            workers = FrozenList(
                group.create_task(_worker(queued, gate=gate, stops=stops))
                for _ in range(min(at_once, len(found)))
            )
            await _stopped(workers, stops=stops)
    except BaseExceptionGroup as crashed:
        return first_crash(crashed)
    return workers


def _in_order[T, E](
    workers: Sequence[Task[FrozenList[_Done[T, E]]]],
) -> Iterator[Result[T, E]]:
    kept = chain.from_iterable(
        worker.result() for worker in workers if not worker.cancelled()
    )
    return (done.result for done in sorted(kept, key=attrgetter("index")))


def _bounded(at_once: int | None) -> int | None:
    if at_once is not None and at_once < 1:
        raise ValueError(at_once)
    return at_once


async def _finished_together[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    at_once: int | None,
    spaced: float,
    stops: Callable[[Result[T, E]], bool],
) -> Iterator[Result[T, E]]:
    match await _together(
        found,
        at_once=at_once if at_once is not None else len(found),
        gate=start_gate(spaced),
        stops=stops,
    ):
        case BaseException() as crash:
            raise crash
        case workers:
            return _in_order(workers)


async def _collected[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    at_once: int | None,
    spaced: float,
) -> Result[FrozenList[T], E]:
    return std.result.collected(
        await _finished_together(
            found, at_once=at_once, spaced=spaced, stops=_failed
        )
    )


def collected[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
    spaced: float = 0,
) -> Effect[FrozenList[T], E, R]:
    return Effect(
        partial(
            _collected,
            FrozenList(found),
            at_once=_bounded(at_once),
            spaced=spaced,
        )
    )


async def _partitioned[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    at_once: int | None,
    spaced: float,
) -> Result[Partition[T, E], Never]:
    return Ok(
        std.result.partitioned(
            await _finished_together(
                found, at_once=at_once, spaced=spaced, stops=_kept_on
            )
        )
    )


def partitioned[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
    spaced: float = 0,
) -> Effect[Partition[T, E], Never, R]:
    return Effect(
        partial(
            _partitioned,
            FrozenList(found),
            at_once=_bounded(at_once),
            spaced=spaced,
        )
    )


def _each[T, U, F, S](
    values: Iterable[T],
    *,
    step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    at_once: int | None,
    spaced: float,
) -> Effect[FrozenList[U], F, S]:
    return collected(
        (settled(Ok(value)) >> step for value in values),
        at_once=at_once,
        spaced=spaced,
    )


def each[T, U, F, S = Never](
    step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    *,
    at_once: int | None = None,
    spaced: float = 0,
) -> Callable[[Iterable[T]], Effect[FrozenList[U], F, S]]:
    return partial(_each, step=step, at_once=at_once, spaced=spaced)


async def _won[T, E](sides: Sequence[Task[Result[T, E]]]) -> Result[T, E]:
    _ = await wait(sides, return_when=FIRST_COMPLETED)
    running = FrozenList(side for side in sides if not side.done())
    finished = FrozenList(side.result() for side in sides if side.done())
    match FrozenList(found for found in finished if isinstance(found, Ok)):
        case [success, *_]:
            for side in running:
                _ = side.cancel()
            return success
        case _ if running:
            return await _won(running)
        case _:
            left, *_ = finished
            return left


async def _raced[T, U, E, F](
    first: Effect[T, E, object], *, other: Effect[U, F, object]
) -> Result[T | U, E | F]:
    try:
        async with TaskGroup() as group:
            sides: Sequence[Task[Result[T | U, E | F]]] = FrozenList((
                group.create_task(ran(first)),
                group.create_task(ran(other)),
            ))
            return await _won(sides)
    except BaseExceptionGroup as crashed:
        raise first_crash(crashed) from None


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
    found: Effect[T, E, object], *, value: Future[T]
) -> Result[T, E]:
    result = await found
    if isinstance(result, Ok):
        value.set_result(result.value)
    return result


def _finishing[T, E](
    steps: Steps[T, E, object], *, value: Future[T]
) -> Generator[Effect[object, E, object] | Err[E, object]]:
    value.set_result((yield from steps))


async def _done[T, E](steps: Callable[[], Steps[T, E, object]]) -> Result[T, E]:
    value = Future[T]()
    running = _finishing(steps(), value=value)
    for step in running:
        result = await step
        if isinstance(result, Err):
            running.close()
            return Err(result.error)
    return Ok(value.result())


def do[**P, T, E, R = Never](
    steps: Callable[P, Steps[T, E, R]],
) -> Callable[P, Effect[T, E, R]]:
    @wraps(steps)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E, R]:
        return Effect(partial(_done, partial(steps, *args, **kwargs)))

    return made


async def _rerun[T, E](
    found: Effect[T, E, object],
    *,
    schedule: Schedule,
    again: Callable[[Result[T, E]], bool],
) -> Result[T, E]:
    for delay in schedule.delays(_found(Random)):
        match await found:
            case ran if again(ran):
                await sleep(delay)
            case ended:
                return ended
    return await found


def _failed_with(ran: Result[object, object], *, kind: type[object]) -> bool:
    return isinstance(ran, Err) and isinstance(ran.error, kind)


def _unmet[T](
    ran: Result[T, object], *, until: Callable[[T], bool] | None
) -> bool:
    match ran:
        case Ok(value):
            return until is None or not until(value)
        case _:
            return False


async def _limited[T, E](
    found: Effect[T, E, object], *, seconds: float
) -> Result[T, E | TimedOut]:
    try:
        async with timeout(seconds):
            return await found
    except TimeoutError:
        return Err(TimedOut(seconds=seconds))


async def _ensured[T, E](
    found: Effect[T, E, object], *, cleanup: Effect[object, Never, object]
) -> Result[T, E]:
    try:
        return await found
    finally:
        _ = await cleanup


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
class _Release:
    __slots__: Sequence[str] = ("release", "services")

    def __init__(
        self,
        *,
        release: Callable[[Ending], Effect[object, Never, object]],
        services: _Services,
    ) -> None:
        self.release: Final = release
        self.services: Final = services

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(
        self,
        _kind: type[BaseException] | None,
        raised: BaseException | None,
        _trace: TracebackType | None,
    ) -> None:
        _ = await _provided(
            self.release(_ending(raised)), services=self.services
        )


async def _acquired[T, E](
    found: Effect[T, E, object],
    *,
    release: Callable[[T, Ending], Effect[object, Never, object]],
) -> Result[T, E]:
    result = await found
    if isinstance(result, Ok):
        await current_scope.get().releases.enter_async_context(
            _Release(
                release=partial(release, result.value),
                services=_provided_services.get(),
            )
        )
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
    return Effect(
        partial(_awaited, partial(_entered, manager), catching=catching)
    )


def scoped[T, E, Rest = Never](
    found: Effect[T, E, Scope | Rest],
) -> Effect[T, E, Rest]:
    return Effect(partial(released_after, partial(within, found=found)))


@final
class Fork[T, E]:
    __slots__: Sequence[str] = ("_joined", "_task")

    def __init__(
        self, task: Task[Result[Result[T, E], Exception]], /, *, joined: Event
    ) -> None:
        self._task: Final[Task[Result[Result[T, E], Exception]]] = task
        self._joined: Final[Event] = joined

    def joined(self) -> Effect[T, E]:
        return Effect(partial(_joined_fork, self._task, joined=self._joined))

    def interrupted(self) -> Effect[None]:
        return Effect(partial(_interrupted, self._task))


async def _joined_fork[T, E](
    task: Task[Result[Result[T, E], Exception]], *, joined: Event
) -> Result[T, E]:
    joined.set()
    match await task:
        case Err(raised):
            raise raised
        case ended:
            return ended.value


async def _interrupted[T](task: Task[T]) -> Result[None, Never]:
    _ = task.cancel()
    _ = await wait((task,))
    return Ok(None)


async def _fork_ended[T](
    task: Task[Result[T, Exception]], *, joined: Event
) -> None:
    _ = await _interrupted(task)
    if task.cancelled() or joined.is_set():
        return
    if isinstance(ended := task.result(), Err):
        raise ended.error


async def _forked[T, E](
    found: Effect[T, E, object],
) -> Result[Fork[T, E], Never]:
    scope = current_scope.get()
    task = scope.forks.create_task(
        _awaited(partial(scoped, found), catching=Exception)
    )
    joined = Event()
    _ = scope.releases.push_async_callback(
        partial(_fork_ended, task, joined=joined)
    )
    return await sleep(0, Ok(Fork(task, joined=joined)))
