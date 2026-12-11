import asyncio
from asyncio import TaskGroup, as_completed, sleep, timeout, to_thread
from functools import partial
from typing import final
lazy from asyncio import Task
lazy from collections.abc import Awaitable, Callable, Iterable, Sequence

import std.result
from std.collections import FrozenList
from std.record import record
from std.result import Err, Ok, Result, collected

type Effect[T, E] = Callable[[], Awaitable[Result[T, E]]]
type Success[T] = Callable[[], Awaitable[Ok[T]]]
type Failure[E] = Callable[[], Awaitable[Err[E]]]


@final
@record
class TimedOut:
    seconds: float


async def _settled[R](result: R) -> R:
    return await sleep(0, result)


def succeeded[T](value: T) -> Success[T]:
    return partial(_settled, Ok(value=value))


def failed[E](error: E) -> Failure[E]:
    return partial(_settled, Err(error=error))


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
    return partial(_attempted, work, catch=catch)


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
    return partial(_awaited, work, catch=catch)


async def _mapped[T, U, E](
    effect: Effect[T, E], *, change: Callable[[T], U]
) -> Result[U, E]:
    return std.result.mapped(await effect(), change=change)


def mapped[T, U, E](
    effect: Effect[T, E], *, change: Callable[[T], U]
) -> Effect[U, E]:
    return partial(_mapped, effect, change=change)


async def _chained[T, U, E](
    effect: Effect[T, E], *, step: Callable[[T], Effect[U, E]]
) -> Result[U, E]:
    match await effect():
        case Ok(value=value):
            return await step(value)()
        case failure:
            return failure


def chained[T, U, E](
    effect: Effect[T, E], *, step: Callable[[T], Effect[U, E]]
) -> Effect[U, E]:
    return partial(_chained, effect, step=step)


async def _recovered[T, E, F](
    effect: Effect[T, E], *, handle: Callable[[E], Effect[T, F]]
) -> Result[T, F]:
    match await effect():
        case Err(error=error):
            return await handle(error)()
        case success:
            return success


def recovered[T, E, F](
    effect: Effect[T, E], *, handle: Callable[[E], Effect[T, F]]
) -> Effect[T, F]:
    return partial(_recovered, effect, handle=handle)


async def _ran[T, E](effect: Effect[T, E]) -> Result[T, E]:
    return await effect()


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
        tasks = FrozenList(
            group.create_task(_ran(effect)) for effect in effects
        )
        await _stopped_at_failure(tasks)
    return collected(task.result() for task in tasks if not task.cancelled())


def gathered[T, E](effects: Iterable[Effect[T, E]]) -> Effect[FrozenList[T], E]:
    return partial(_gathered, FrozenList(effects))


async def _retried[T, E](
    effect: Effect[T, E], *, attempts: int
) -> Result[T, E]:
    result = await effect()
    if isinstance(result, Ok) or attempts <= 1:
        return result
    return await _retried(effect, attempts=attempts - 1)


def retried[T, E](effect: Effect[T, E], *, attempts: int) -> Effect[T, E]:
    return partial(_retried, effect, attempts=attempts)


def _widened[T, E](result: Result[T, E]) -> Result[T, E | TimedOut]:
    match result:
        case Err(error=error):
            return Err(error=error)
        case success:
            return success


async def _limited[T, E](
    effect: Effect[T, E], *, seconds: float
) -> Result[T, E | TimedOut]:
    try:
        async with timeout(seconds):
            return _widened(await effect())
    except TimeoutError:
        return Err(error=TimedOut(seconds=seconds))


def limited[T, E](
    effect: Effect[T, E], *, seconds: float
) -> Effect[T, E | TimedOut]:
    return partial(_limited, effect, seconds=seconds)


def run[T, E](effect: Effect[T, E]) -> Result[T, E]:
    return asyncio.run(_ran(effect))
