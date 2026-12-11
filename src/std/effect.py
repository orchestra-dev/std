import asyncio
from asyncio import Future, TaskGroup, as_completed, timeout, to_thread
from functools import partial, wraps
from typing import Final, Never, TypeIs, final
lazy from asyncio import Task
lazy from collections.abc import (
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Sequence,
)

from std.collections import FrozenList
from std.record import record
from std.result import Err, Ok, Result, collected, outcome


@final
@record
class TimedOut:
    seconds: float


@final
class Effect[T, E]:
    __slots__: Sequence[str] = ("_work",)

    def __init__(self, work: Callable[[], Awaitable[Result[T, E]]], /) -> None:
        self._work: Final[Callable[[], Awaitable[Result[T, E]]]] = work

    def __await__(self) -> Generator[object, None, Result[T, E]]:
        return self._work().__await__()

    def __iter__(self) -> Generator[Effect[T, E], None, T]:
        value: Future[T] = Future()
        yield Effect(partial(_kept, self, value=value))
        return value.result()

    def __rshift__[U, F = Never](
        self, step: Callable[[T], Effect[U, F] | Result[U, F] | U]
    ) -> Effect[U, E | F]:
        return Effect(partial(_next, self, step=step))

    def __or__[U, F = Never](
        self, handle: Callable[[E], Effect[U, F] | Result[U, F] | U]
    ) -> Effect[T | U, F]:
        return Effect(partial(_recovered, self, handle=handle))

    def __and__[U, F](self, other: Effect[U, F]) -> Effect[tuple[T, U], E | F]:
        return gathered((self >> _left, other >> _right)) >> _pair

    def retried(self, *, attempts: int) -> Effect[T, E]:
        return Effect(partial(_retried, self, attempts=attempts))

    def limited(self, *, seconds: float) -> Effect[T, E | TimedOut]:
        return Effect(partial(_limited, self, seconds=seconds))


type Steps[T, E] = Generator[Effect[object, E], None, T]


def effect[**P, T, E](
    work: Callable[P, Awaitable[Result[T, E]]],
) -> Callable[P, Effect[T, E]]:
    @wraps(work)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E]:
        return Effect(partial(work, *args, **kwargs))

    return made


async def _ran[T, E](found: Effect[T, E]) -> Result[T, E]:
    return await found


def _running[T, E](
    found: Effect[T, E] | Result[T, E] | T,
) -> TypeIs[Effect[T, E]]:
    return isinstance(found, Effect)


async def _settled[T, E](
    found: Effect[T, E] | Result[T, E] | T,
) -> Result[T, E]:
    if _running(found):
        return await found
    return outcome(found)


async def _next[T, U, E, F](
    first: Effect[T, E], *, step: Callable[[T], Effect[U, F] | Result[U, F] | U]
) -> Result[U, E | F]:
    match await first:
        case Ok(value=value):
            return await _settled(step(value))
        case failure:
            return failure


async def _recovered[T, U, E, F](
    first: Effect[T, E],
    *,
    handle: Callable[[E], Effect[U, F] | Result[U, F] | U],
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
    effects: Sequence[Effect[T, E]],
) -> Result[FrozenList[T], E]:
    async with TaskGroup() as group:
        tasks = FrozenList(group.create_task(_ran(found)) for found in effects)
        await _stopped_at_failure(tasks)
    return collected(task.result() for task in tasks if not task.cancelled())


def gathered[T, E](effects: Iterable[Effect[T, E]]) -> Effect[FrozenList[T], E]:
    return Effect(partial(_gathered, FrozenList(effects)))


def _each[T, U, F](
    values: Iterable[T], *, step: Callable[[T], Effect[U, F]]
) -> Effect[FrozenList[U], F]:
    return gathered(map(step, values))


def each[T, U, F](
    step: Callable[[T], Effect[U, F]],
) -> Callable[[Iterable[T]], Effect[FrozenList[U], F]]:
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


async def _kept[T, E](found: Effect[T, E], *, value: Future[T]) -> Result[T, E]:
    result = await found
    if isinstance(result, Ok):
        value.set_result(result.value)
    return result


def _finishing[T, E](
    steps: Steps[T, E], *, value: Future[T]
) -> Generator[Effect[object, E]]:
    value.set_result((yield from steps))


async def _sequenced[T, E](steps: Callable[[], Steps[T, E]]) -> Result[T, E]:
    value: Future[T] = Future()
    running = _finishing(steps(), value=value)
    for step in running:
        result = await step
        if isinstance(result, Err):
            running.close()
            return result
    return Ok(value=value.result())


def sequenced[**P, T, E](
    steps: Callable[P, Steps[T, E]],
) -> Callable[P, Effect[T, E]]:
    @wraps(steps)
    def made(*args: P.args, **kwargs: P.kwargs) -> Effect[T, E]:
        return Effect(partial(_sequenced, partial(steps, *args, **kwargs)))

    return made


async def _retried[T, E](found: Effect[T, E], *, attempts: int) -> Result[T, E]:
    result = await found
    if isinstance(result, Ok) or attempts <= 1:
        return result
    return await _retried(found, attempts=attempts - 1)


async def _limited[T, E](
    found: Effect[T, E], *, seconds: float
) -> Result[T, E | TimedOut]:
    try:
        async with timeout(seconds):
            return await found
    except TimeoutError:
        return Err(error=TimedOut(seconds=seconds))


def run[T, E](found: Effect[T, E]) -> Result[T, E]:
    return asyncio.run(_ran(found))
