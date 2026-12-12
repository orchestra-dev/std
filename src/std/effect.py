from asyncio import (
    FIRST_COMPLETED,
    CancelledError,
    Event,
    Future,
    Semaphore,
    TaskGroup,
    as_completed,
    current_task,
    sleep,
    timeout,
    to_thread,
    wait,
)
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from contextvars import ContextVar
from functools import partial, wraps
from itertools import chain
from secrets import token_hex
from time import time_ns
from typing import Final, Never, Protocol, Self, TypeIs, final, overload
lazy from asyncio import Task
lazy from collections.abc import (
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
lazy from contextlib import AbstractContextManager
lazy from datetime import datetime
lazy from types import TracebackType

lazy from _typeshed import DataclassInstance

import std.result
from std.collections import FrozenList, FrozenOrderedDict, OrderedMapping
from std.record import error, record
from std.result import Err, Ok, Partition, Result, failing, outcome
from std.schedule import RandomPort, Schedule


@final
@record
class TimedOut:
    seconds: float


@final
@record
class Cancelled: ...


@final
@record
class Defect:
    exception: BaseException


type Exit[T, E] = Result[T, E] | Defect | Cancelled
type Ending = Exit[None, object]


@final
@error
class FailedError(Exception):
    error: object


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

    async def services(self, scope: _Opened) -> Result[_Services, E]:
        return await _within(scope, found=self._build) >> partial(
            _serving, tag=self._tag
        )


@final
class _Fed[E]:
    __slots__: Sequence[str] = ("_parts",)

    def __init__(self, parts: Sequence[_Builds[E]], /) -> None:
        self._parts: Final[Sequence[_Builds[E]]] = parts

    def tags(self) -> Iterator[type]:
        return chain.from_iterable(part.tags() for part in self._parts)

    async def services(self, scope: _Opened) -> Result[_Services, E]:
        return await _fed(scope, parts=self._parts, earlier=_no_services)


@final
class _Joined[E]:
    __slots__: Sequence[str] = ("_parts",)

    def __init__(self, parts: Sequence[_Builds[E]], /) -> None:
        self._parts: Final[Sequence[_Builds[E]]] = parts

    def tags(self) -> Iterator[type]:
        return chain.from_iterable(part.tags() for part in self._parts)

    async def services(self, scope: _Opened) -> Result[_Services, E]:
        return await _joined(scope, parts=self._parts, earlier=_no_services)


type _Builds[E] = _Build[E] | _Fed[E] | _Joined[E]
_nothing: Final[_Joined[Never]] = _Joined(())


@final
class Provides[R, E = Never, S = Never]:
    __slots__: Sequence[str] = ("_builds",)

    def __init__(self, builds: _Builds[E] = _nothing, /) -> None:
        self._builds: Final[_Builds[E]] = builds

    def __and__[O, F, Q](
        self, other: Provides[O, F, Q]
    ) -> Provides[R | O, E | F, S | Q]:
        return Provides(_Joined((self._builds, other._builds)))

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
        return Provides(_Fed((self._builds, other._builds)))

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
                _released_after,
                partial(_built, found=found, builds=self._builds),
            )
        )


_no_attributes: Final[FrozenOrderedDict[str, Attribute]] = FrozenOrderedDict()


@final
class Effect[T, E = Never, R = Never]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Callable[[], Awaitable[Result[T, E]]], /) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work

    def __await__(self) -> Generator[object, None, Result[T, E]]:
        return self._work().__await__()

    def __iter__(self) -> Generator[Effect[T, E, R], None, T]:
        value: Future[T] = Future()
        yield Effect(partial(_kept, self, value=value))
        return value.result()

    def __rshift__[U, F = Never, S = Never](
        self,
        step: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[U, E | F, R | S]:
        return Effect(partial(_next, self, step=step))

    def __or__[U, F = Never, S = Never](
        self,
        handle: Callable[[E], Effect[U, F, S] | Result[U, F] | U]
        | Effect[U, F, S]
        | Result[U, F],
    ) -> Effect[T | U, F, R | S]:
        return Effect(partial(_recovered, self, handle=handle))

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
        self,
        step: Callable[[T], Effect[object, F, S] | Result[object, F] | object],
    ) -> Effect[T, E | F, R | S]:
        return Effect(partial(_on_success, self, step=step))

    def on_failure[F = Never, S = Never](
        self,
        step: Callable[[E], Effect[object, F, S] | Result[object, F] | object],
    ) -> Effect[T, E | F, R | S]:
        return Effect(partial(_on_failure, self, step=step))

    def exited(self) -> Effect[Exit[T, E], Never, R]:
        return Effect(partial(_exited, self))

    def retried(self, schedule: Schedule, /) -> Effect[T, E, R | Random]:
        return Effect(partial(_rerun, self, schedule=schedule, again=Err))

    def repeated(self, schedule: Schedule, /) -> Effect[T, E, R | Random]:
        return Effect(partial(_rerun, self, schedule=schedule, again=Ok))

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
        attributes: Mapping[str, Attribute] = _no_attributes,
    ) -> Effect[T, E, R | Tracer]:
        return Effect(
            partial(
                _traced,
                self,
                name=name,
                attributes=FrozenOrderedDict(attributes),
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


type Attribute = str | bool | int | float


@final
@record
class Span:
    trace_id: str
    span_id: str
    parent_id: str | None
    name: str
    started_ns: int
    ended_ns: int
    ending: Ending
    attributes: FrozenOrderedDict[str, Attribute]


class TracerPort(Protocol):
    def export(self, _span: Span, /) -> None: ...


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
        self._attributes: FrozenOrderedDict[str, Attribute] = FrozenOrderedDict(
            attributes
        )

    @property
    def trace_id(self) -> str:
        return self._trace_id

    @property
    def span_id(self) -> str:
        return self._span_id

    def annotate(self, attributes: OrderedMapping[str, Attribute]) -> None:
        self._attributes |= attributes

    def ended(self, ending: Ending) -> Span:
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


def _ending_attributes(ending: Ending) -> FrozenOrderedDict[str, Attribute]:
    match ending:
        case Ok():
            return FrozenOrderedDict()
        case Err(error):
            return FrozenOrderedDict({"error.type": type(error).__name__})
        case Defect(exception=exception):
            return FrozenOrderedDict({"error.type": type(exception).__name__})
        case _:
            return FrozenOrderedDict({"std.cancelled": True})


def _result_ending[T, E](result: Result[T, E]) -> Ending:
    match result:
        case Err(error):
            return Err(error)
        case _:
            return Ok(None)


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
        exporter.export(opened.ended(_ending(raised)))
        raise
    finally:
        _open_span.reset(token)
    exporter.export(opened.ended(_result_ending(result)))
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
    return Effect(partial(_annotated, FrozenOrderedDict(attributes)))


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
    return FrozenOrderedDict({
        tag: _Provided(tag=tag, implementation=implementation)
    })


async def _fed[E](
    scope: _Opened, *, parts: Sequence[_Builds[E]], earlier: _Services
) -> Result[_Services, E]:
    match parts:
        case [first, *rest]:
            match await _provided(first.services(scope), services=earlier):
                case Ok(later):
                    return await _fed(
                        scope, parts=rest, earlier=earlier | later
                    )
                case failure:
                    return failure
        case _:
            return Ok(earlier)


async def _joined[E](
    scope: _Opened, *, parts: Sequence[_Builds[E]], earlier: _Services
) -> Result[_Services, E]:
    match parts:
        case [first, *rest]:
            match await first.services(scope):
                case Ok(later):
                    return await _joined(
                        scope, parts=rest, earlier=earlier | later
                    )
                case failure:
                    return failure
        case _:
            return Ok(earlier)


async def _built[T, E, F](
    scope: _Opened, *, found: Effect[T, F, object], builds: _Builds[E]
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


@overload
def effect[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]], /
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
    if work is not None:
        return _effects(work)
    return _effects


async def _ran[T, E](found: Effect[T, E, object]) -> Result[T, E]:
    return await found


def _running[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> TypeIs[Effect[T, E, object]]:
    return isinstance(found, Effect)


async def _resolved[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> Result[T, E]:
    if _running(found):
        return await found
    return outcome(found)


async def _continued[A, U, F](
    given: A,
    *,
    step: Callable[[A], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Result[U, F]:
    match step:
        case Effect() | Ok() | Err() as following:
            return await following
        case _:
            return await _resolved(step(given))


async def _next[T, U, E, F](
    first: Effect[T, E, object],
    *,
    step: Callable[[T], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Result[U, E | F]:
    match await first:
        case Ok(value):
            return await _continued(value, step=step)
        case failure:
            return Err(failure.error)


async def _recovered[T, U, E, F](
    first: Effect[T, E, object],
    *,
    handle: Callable[[E], Effect[U, F, object] | Result[U, F] | U]
    | Effect[U, F, object]
    | Result[U, F],
) -> Result[T | U, F]:
    match await first:
        case Err(error):
            return await _continued(error, step=handle)
        case success:
            return Ok(success.value)


async def _merged[T, E](found: Effect[T, E, object]) -> Ok[T | E]:
    return (await found).merged()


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
                Err(failure.error).on(kind) | partial(_continued, step=handle)
            )


def _cancelled_from_outside() -> bool:
    match current_task():
        case None:
            return True
        case task:
            return task.cancelling() == 0


@final
@record
class _Exiting[T, E]:
    ended: Future[Exit[T, E]]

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
    ended: Future[Exit[T, E]] = Future()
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
    step: Callable[[T], Effect[object, F, object] | Result[object, F] | object],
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
    step: Callable[[E], Effect[object, F, object] | Result[object, F] | object],
) -> Result[T, E | F]:
    match result := await first:
        case Err(error):
            seen = await _resolved(step(error))
            return result.on_failure(lambda _: seen)
        case success:
            return success


async def _threaded[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catch: type[X] | tuple[()]
) -> Result[T, E | X]:
    try:
        return outcome(await to_thread(work))
    except catch as error:
        return Err(error)


@overload
def threaded[T, E = Never](
    work: Callable[[], Result[T, E] | T],
) -> Effect[T, E]: ...


@overload
def threaded[T, X: Exception, E = Never](
    work: Callable[[], Result[T, E] | T], *, catch: type[X]
) -> Effect[T, E | X]: ...


def threaded[T, E, X: Exception](
    work: Callable[[], Result[T, E] | T], *, catch: type[X] | tuple[()] = ()
) -> Effect[T, E | X]:
    return Effect(partial(_threaded, work, catch=catch))


async def _awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catch: type[X] | tuple[()]
) -> Result[T, X]:
    try:
        return Ok(await work())
    except catch as error:
        return Err(error)


@overload
def awaited[T](work: Callable[[], Awaitable[T]]) -> Effect[T]: ...


@overload
def awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catch: type[X]
) -> Effect[T, X]: ...


def awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catch: type[X] | tuple[()] = ()
) -> Effect[T, X]:
    return Effect(partial(_awaited, work, catch=catch))


def _failed[T, E](found: Result[T, E]) -> TypeIs[Err[E, T]]:
    return isinstance(found, Err)


def _kept_on(_: Result[object, object]) -> bool:
    return False


async def _stopped[T, E](
    tasks: Sequence[Task[Result[T, E]]],
    *,
    slots: Semaphore,
    stops: Callable[[Result[T, E]], bool],
) -> None:
    async for done in as_completed(tasks):
        if stops(done.result()):
            for task in tasks:
                _ = task.cancel()
            return
        slots.release()


async def _slotted[T, E](
    found: Effect[T, E, object] | Result[T, E], *, slots: Semaphore
) -> Result[T, E]:
    _ = await slots.acquire()
    return await found


async def _together[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    slots: Semaphore,
    stops: Callable[[Result[T, E]], bool],
) -> Sequence[Task[Result[T, E]]] | BaseException:
    try:
        async with TaskGroup() as group:
            tasks = FrozenList(
                group.create_task(_slotted(item, slots=slots)) for item in found
            )
            await _stopped(tasks, slots=slots, stops=stops)
    except BaseExceptionGroup as crashed:
        return _first_crash(crashed)
    return tasks


def _first_crash(crashed: BaseExceptionGroup[BaseException]) -> BaseException:
    first, *others = crashed.exceptions
    for other in others:
        first.add_note(f"raised alongside {other!r}")
    return first


async def _finished_together[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]],
    *,
    at_once: int | None,
    stops: Callable[[Result[T, E]], bool],
) -> Iterator[Result[T, E]]:
    slots = Semaphore(at_once if at_once is not None else len(found))
    match await _together(found, slots=slots, stops=stops):
        case BaseException() as crash:
            raise crash
        case tasks:
            return (task.result() for task in tasks if not task.cancelled())


async def _collected[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]], *, at_once: int | None
) -> Result[FrozenList[T], E]:
    return std.result.collected(
        await _finished_together(found, at_once=at_once, stops=_failed)
    )


def collected[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
) -> Effect[FrozenList[T], E, R]:
    return Effect(partial(_collected, FrozenList(found), at_once=at_once))


async def _partitioned[T, E](
    found: Sequence[Effect[T, E, object] | Result[T, E]], *, at_once: int | None
) -> Result[Partition[T, E], Never]:
    return Ok(
        std.result.partitioned(
            await _finished_together(found, at_once=at_once, stops=_kept_on)
        )
    )


def partitioned[T, E, R = Never](
    found: Iterable[Effect[T, E, R] | Result[T, E]],
    /,
    *,
    at_once: int | None = None,
) -> Effect[Partition[T, E], Never, R]:
    return Effect(partial(_partitioned, FrozenList(found), at_once=at_once))


def _each[T, U, F, S](
    values: Iterable[T],
    *,
    step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    at_once: int | None,
) -> Effect[FrozenList[U], F, S]:
    return collected(map(step, values), at_once=at_once)


def each[T, U, F, S = Never](
    step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    *,
    at_once: int | None = None,
) -> Callable[[Iterable[T]], Effect[FrozenList[U], F, S]]:
    return partial(_each, step=step, at_once=at_once)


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
            sides: FrozenList[Task[Result[T | U, E | F]]] = FrozenList((
                group.create_task(_ran(first)),
                group.create_task(_ran(other)),
            ))
            return await _won(sides)
    except BaseExceptionGroup as crashed:
        raise _first_crash(crashed) from None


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
    value: Future[T] = Future()
    running = _finishing(steps(), value=value)
    for step in running:
        result = await step
        if isinstance(result, Err):
            running.close()
            return Err(result.error)
    return Ok(value.result())


def do[**P, T, E, R](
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
    again: type[Ok[object] | Err[object]],
) -> Result[T, E]:
    for delay in schedule.delays(random=_found(Random)):
        match await found:
            case ran if isinstance(ran, again):
                await sleep(delay)
            case ended:
                return ended
    return await found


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


@final
@record
class _Opened:
    releases: AsyncExitStack[bool | None]
    forks: TaskGroup


_scope: Final[ContextVar[_Opened]] = ContextVar("_scope")


async def _within[T, E](
    scope: _Opened, *, found: Effect[T, E, object]
) -> Result[T, E]:
    token = _scope.set(scope)
    try:
        return await found
    finally:
        _scope.reset(token)


async def _opened_and_released[T, E](
    work: Callable[[_Opened], Awaitable[Result[T, E]]],
    *,
    ended: Future[Result[T, E]],
) -> BaseException | None:
    try:
        async with TaskGroup() as forks, AsyncExitStack() as releases:
            ended.set_result(
                await work(_Opened(releases=releases, forks=forks))
            )
            if isinstance(failure := ended.result(), Err):
                raise FailedError(error=failure.error)
    except BaseExceptionGroup as crashed:
        return _first_crash(crashed)
    return None


async def _released_after[T, E](
    work: Callable[[_Opened], Awaitable[Result[T, E]]],
) -> Result[T, E]:
    ended: Future[Result[T, E]] = Future()
    if not isinstance(
        crash := await _opened_and_released(work, ended=ended),
        FailedError | None,
    ):
        raise crash
    return ended.result()


def scoped[T, E, Rest = Never](
    found: Effect[T, E, Scope | Rest],
) -> Effect[T, E, Rest]:
    return Effect(partial(_released_after, partial(_within, found=found)))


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
@record
class _Release:
    release: Callable[[Ending], Effect[object, Never, object]]
    services: _Services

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
        await _scope.get().releases.enter_async_context(
            _Release(
                release=partial(release, result.value),
                services=_provided_services.get(),
            )
        )
    return result


async def _entered[A, X: Exception](
    manager: Callable[
        [], AbstractAsyncContextManager[A] | AbstractContextManager[A]
    ],
    *,
    catch: type[X],
) -> Result[A, X]:
    releases = _scope.get().releases
    try:
        match manager():
            case AbstractAsyncContextManager() as opened:
                return Ok(await releases.enter_async_context(opened))
            case opened:
                return Ok(releases.enter_context(opened))
    except catch as error:
        return Err(error)


def entered[A, X: Exception](
    manager: Callable[
        [], AbstractAsyncContextManager[A] | AbstractContextManager[A]
    ],
    *,
    catch: type[X],
) -> Effect[A, X, Scope]:
    return Effect(partial(_entered, manager, catch=catch))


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
    scope = _scope.get()
    task = scope.forks.create_task(
        _awaited(
            partial(_released_after, partial(_within, found=found)),
            catch=Exception,
        )
    )
    joined = Event()
    _ = scope.releases.push_async_callback(
        partial(_fork_ended, task, joined=joined)
    )
    return await sleep(0, Ok(Fork(task, joined=joined)))
