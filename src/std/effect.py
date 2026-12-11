import asyncio
from asyncio import Future, TaskGroup, as_completed, sleep, timeout, to_thread
from contextvars import ContextVar
from functools import partial, wraps
from typing import Final, Never, TypeIs, final, overload
lazy from asyncio import Task
lazy from collections.abc import (
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Sequence,
)

from std.collections import FrozenList, FrozenOrderedDict
from std.record import record
from std.result import Err, Ok, Result, collected, outcome


@final
@record
class TimedOut:
    seconds: float


@final
class _Service[A]:
    __slots__: Sequence[str] = ("_implementation", "_kind")

    def __init__(self, *, kind: type[A], implementation: A) -> None:
        self._kind: Final[type[A]] = kind
        self._implementation: Final[A] = implementation

    @property
    def kind(self) -> type[A]:
        return self._kind

    @property
    def implementation(self) -> A:
        return self._implementation


type _Services = FrozenOrderedDict[type, _Service[object]]


@final
class Provides[R]:
    __slots__: Sequence[str] = ("_services",)

    def __init__(self, services: _Services, /) -> None:
        self._services: Final[_Services] = services

    def __and__[S](self, other: Provides[S]) -> Provides[R | S]:
        return Provides(self._services | other._services)

    def __contains__(self, service: type[R]) -> bool:
        return service in self._services

    def __call__[T, E](self, found: Effect[T, E, R]) -> Effect[T, E]:
        return Effect(partial(_provided, found, services=self._services))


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
        self, step: Callable[[T], Effect[U, F, S] | Result[U, F] | U]
    ) -> Effect[U, E | F, R | S]:
        return Effect(partial(_next, self, step=step))

    def __or__[U, F = Never, S = Never](
        self, handle: Callable[[E], Effect[U, F, S] | Result[U, F] | U]
    ) -> Effect[T | U, F, R | S]:
        return Effect(partial(_recovered, self, handle=handle))

    def __and__[U, F, S](
        self, other: Effect[U, F, S]
    ) -> Effect[tuple[T, U], E | F, R | S]:
        return gathered((self >> _left, other >> _right)) >> _pair

    def retried(self, *, attempts: int) -> Effect[T, E, R]:
        return Effect(partial(_retried, self, attempts=attempts))

    def limited(self, *, seconds: float) -> Effect[T, E | TimedOut, R]:
        return Effect(partial(_limited, self, seconds=seconds))

    def provided(self, services: Provides[R]) -> Effect[T, E]:
        return services(self)


def _provision[A](implementation: A, *, service: type[A]) -> Provides[A]:
    return Provides(
        FrozenOrderedDict((
            (service, _Service(kind=service, implementation=implementation)),
        ))
    )


def provides[A](service: type[A]) -> Callable[[A], Provides[A]]:
    return partial(_provision, service=service)


_no_services: Final[_Services] = FrozenOrderedDict()
_provided_services: Final[ContextVar[_Services]] = ContextVar(
    "_provided_services", default=_no_services
)


def _serves[A](
    found: _Service[object], *, service: type[A]
) -> TypeIs[_Service[A]]:
    return found.kind is service


def _found[A](service: type[A]) -> A:
    services = _provided_services.get()
    match services.get(service):
        case _Service() as found if _serves(found, service=service):
            return found.implementation
        case _:
            raise LookupError(service)


async def _needed[A](service: type[A]) -> Result[A, Never]:
    return await sleep(0, Ok(value=_found(service)))


def need[A](service: type[A]) -> Effect[A, Never, A]:
    return Effect(partial(_needed, service))


async def _provided[T, E](
    found: Effect[T, E, object], *, services: _Services
) -> Result[T, E]:
    token = _provided_services.set(_provided_services.get() | services)
    try:
        return await found
    finally:
        _provided_services.reset(token)


type Steps[T, E, R = Never] = Generator[Effect[object, E, R], None, T]


def effect[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]],
) -> Callable[P, Effect[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E]:
        return Effect(partial(work, *args, **kwargs))

    return made


async def _ran[T, E](found: Effect[T, E, object]) -> Result[T, E]:
    return await found


def _running[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> TypeIs[Effect[T, E, object]]:
    return isinstance(found, Effect)


async def _settled[T, E](
    found: Effect[T, E, object] | Result[T, E] | T,
) -> Result[T, E]:
    if _running(found):
        return await found
    return outcome(found)


async def _next[T, U, E, F](
    first: Effect[T, E, object],
    *,
    step: Callable[[T], Effect[U, F, object] | Result[U, F] | U],
) -> Result[U, E | F]:
    match await first:
        case Ok(value=value):
            return await _settled(step(value))
        case failure:
            return failure


async def _recovered[T, U, E, F](
    first: Effect[T, E, object],
    *,
    handle: Callable[[E], Effect[U, F, object] | Result[U, F] | U],
) -> Result[T | U, F]:
    match await first:
        case Err(error=error):
            return await _settled(handle(error))
        case success:
            return success


async def _attempted[T, X: Exception](
    work: Callable[[], T], *, catch: type[X]
) -> Result[T, X]:
    try:
        return Ok(value=await to_thread(work))
    except catch as error:
        return Err(error=error)


def attempted[T, X: Exception](
    work: Callable[[], T], *, catch: type[X]
) -> Effect[T, X]:
    return Effect(partial(_attempted, work, catch=catch))


async def _awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catch: type[X]
) -> Result[T, X]:
    try:
        return Ok(value=await work())
    except catch as error:
        return Err(error=error)


def awaited[T, X: Exception](
    work: Callable[[], Awaitable[T]], *, catch: type[X]
) -> Effect[T, X]:
    return Effect(partial(_awaited, work, catch=catch))


async def _stopped_at_failure[T, E](
    tasks: Sequence[Task[Result[T, E]]],
) -> None:
    async for done in as_completed(tasks):
        if isinstance(done.result(), Err):
            for task in tasks:
                _ = task.cancel()
            return


async def _gathered[T, E](
    effects: Sequence[Effect[T, E, object]],
) -> Result[FrozenList[T], E]:
    async with TaskGroup() as group:
        tasks = FrozenList(group.create_task(_ran(found)) for found in effects)
        await _stopped_at_failure(tasks)
    return collected(task.result() for task in tasks if not task.cancelled())


def gathered[T, E, R](
    effects: Iterable[Effect[T, E, R]],
) -> Effect[FrozenList[T], E, R]:
    return Effect(partial(_gathered, FrozenList(effects)))


def _each[T, U, F, S](
    values: Iterable[T], *, step: Callable[[T], Effect[U, F, S]]
) -> Effect[FrozenList[U], F, S]:
    return gathered(map(step, values))


def each[T, U, F, S](
    step: Callable[[T], Effect[U, F, S]],
) -> Callable[[Iterable[T]], Effect[FrozenList[U], F, S]]:
    return partial(_each, step=step)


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
) -> Generator[Effect[object, E, object]]:
    value.set_result((yield from steps))


async def _done[T, E](steps: Callable[[], Steps[T, E, object]]) -> Result[T, E]:
    value: Future[T] = Future()
    running = _finishing(steps(), value=value)
    for step in running:
        result = await step
        if isinstance(result, Err):
            running.close()
            return result
    return Ok(value=value.result())


def do[**P, T, E, R](
    steps: Callable[P, Steps[T, E, R]],
) -> Callable[P, Effect[T, E, R]]:
    @wraps(steps)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E, R]:
        return Effect(partial(_done, partial(steps, *args, **kwargs)))

    return made


async def _retried[T, E](
    found: Effect[T, E, object], *, attempts: int
) -> Result[T, E]:
    result = await found
    if isinstance(result, Ok) or attempts <= 1:
        return result
    return await _retried(found, attempts=attempts - 1)


async def _limited[T, E](
    found: Effect[T, E, object], *, seconds: float
) -> Result[T, E | TimedOut]:
    try:
        async with timeout(seconds):
            return await found
    except TimeoutError:
        return Err(error=TimedOut(seconds=seconds))


@overload
def run[T, E](found: Effect[T, E]) -> Result[T, E]: ...


@overload
def run[T, E, R](
    found: Effect[T, E, R], *, services: Provides[R]
) -> Result[T, E]: ...


def run[T, E, R](
    found: Effect[T, E, R], *, services: Provides[R] | None = None
) -> Result[T, E]:
    return asyncio.run(_ran(services(found) if services is not None else found))
