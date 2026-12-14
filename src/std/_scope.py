from asyncio import CancelledError, Queue, get_running_loop, sleep
from contextlib import (
    AsyncExitStack,
    asynccontextmanager,
    nullcontext,
    suppress,
)
from contextvars import ContextVar
from typing import Final, Never, final
lazy from asyncio import AbstractEventLoop
lazy from collections.abc import AsyncGenerator, Awaitable, Callable
lazy from contextlib import AbstractContextManager

import anyio
import anyio.abc
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from std.collections import FrozenOrderedDict
from std.record import error, stateful
from std.result import Err, Result, value


@final
@error
class FailedError(Exception):
    error: object


@final
@stateful
class Opened:
    releases: AsyncExitStack[bool | None]
    forks: anyio.abc.TaskGroup


@final
@stateful
class StartGate:
    seconds: float
    earliest: Queue[float]


async def passed(gate: StartGate) -> None:
    now = get_running_loop().time()
    start = max(now, gate.earliest.get_nowait())
    gate.earliest.put_nowait(start + gate.seconds)
    await sleep(start - now)


def start_gate(seconds: float) -> StartGate:
    earliest = Queue[float](maxsize=1)
    earliest.put_nowait(get_running_loop().time())
    return StartGate(seconds=seconds, earliest=earliest)


no_attributes: Final[FrozenOrderedDict[str, Never]] = FrozenOrderedDict()
current_scope: Final[ContextVar[Opened]] = ContextVar("current_scope")


clock_work: Final[ContextVar[Callable[[], AbstractContextManager[None]]]] = (
    ContextVar("clock_work", default=nullcontext)
)


def real_work() -> AbstractContextManager[None]:
    return clock_work.get()()


async def worker_capacity(
    grant: Awaitable[Result[int, Never]],
) -> anyio.CapacityLimiter:
    workers = max(0, value(await grant) - 1)
    return anyio.CapacityLimiter(workers)


def memory_channel[T]() -> tuple[
    MemoryObjectSendStream[T], MemoryObjectReceiveStream[T]
]:
    return anyio.create_memory_object_stream()


async def before_deadline[T, F](
    work: Awaitable[T], *, seconds: float, otherwise: F
) -> T | F:
    with anyio.move_on_after(seconds) as deadline:
        result = await work
        if not deadline.cancel_called:
            return result
    return otherwise


def _group_error(crashed: BaseExceptionGroup[BaseException]) -> BaseException:
    match crashed.exceptions:
        case (only,):
            return only
        case _:
            return crashed


async def within[T, E](
    scope: Opened, *, found: Awaitable[Result[T, E]]
) -> Result[T, E]:
    with current_scope.set(scope):
        return await found


async def ran[T, E](found: Awaitable[Result[T, E]]) -> Result[T, E]:
    return await found


async def finalized(cleanup: Awaitable[object]) -> None:
    with anyio.CancelScope(shield=True):
        _ = await cleanup


@asynccontextmanager
async def task_group() -> AsyncGenerator[anyio.abc.TaskGroup]:
    try:
        async with anyio.create_task_group() as group:
            yield group
            return
    except BaseExceptionGroup as crashed:
        raise _group_error(crashed) from None
    raise CancelledError


async def _running[T, E](
    work: Callable[[Opened], Awaitable[Result[T, E]]],
    *,
    releases: AsyncExitStack[bool | None],
) -> Result[T, E]:
    async with task_group() as forks:
        result = await work(Opened(releases=releases, forks=forks))
        forks.cancel()
        return result


async def _unwind(
    releases: AsyncExitStack[bool | None], cause: BaseException
) -> None:
    async with releases:
        raise cause


async def released_after[T, E](
    work: Callable[[Opened], Awaitable[Result[T, E]]],
) -> Result[T, E]:
    releases = AsyncExitStack[bool | None]()
    try:
        found = await _running(work, releases=releases)
    except BaseException as crash:
        await finalized(_unwind(releases, crash))
        raise
    if isinstance(found, Err):
        with suppress(FailedError):
            await finalized(_unwind(releases, FailedError(error=found.error)))
    else:
        await finalized(releases.aclose())
    return found


def run_with_clock[T](
    work: Callable[[], Awaitable[T]], *, loop: Callable[[], AbstractEventLoop]
) -> T:
    return anyio.run(work, backend_options={"loop_factory": loop})
