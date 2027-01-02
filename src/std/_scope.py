from asyncio import CancelledError, LifoQueue, Queue, get_running_loop, sleep
from contextlib import (
    AsyncExitStack,
    ExitStack,
    asynccontextmanager,
    nullcontext,
)
from contextvars import ContextVar
from functools import partial
from typing import Final, Never, final
lazy from asyncio import AbstractEventLoop
lazy from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Iterator,
    Sequence,
)
lazy from contextlib import AbstractAsyncContextManager, AbstractContextManager
lazy from types import TracebackType

import anyio
import anyio.abc
from anyio.lowlevel import checkpoint_if_cancelled
lazy from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from std.collections import FrozenOrderedDict
from std.record import error, stateful
from std.result import Err, FailureError, Result, value


@final
@error
class FailedError(Exception):
    error: object


type Release = Callable[[BaseException | None], Awaitable[None] | None]


@final
class _ReleaseJournal:
    __slots__: Sequence[str] = ("active", "failures")

    def __init__(self) -> None:
        self.active: BaseException | None = None
        self.failures: Final[Queue[BaseException]] = Queue()

    def __enter__(self) -> None:
        return None

    def __exit__(
        self,
        _kind: type[BaseException] | None,
        raised: BaseException | None,
        _trace: TracebackType | None,
    ) -> bool:
        if raised is not None and raised is not self.active:
            self.failures.put_nowait(raised)
        self.active = raised
        return True


@final
@stateful
class Releases:
    pending: LifoQueue[Release]
    journal: _ReleaseJournal

    def enter_context[T](self, manager: AbstractContextManager[T]) -> T:
        stack = ExitStack()
        _ = stack.enter_context(self.journal)
        acquired = stack.enter_context(manager)
        self.pending.put_nowait(partial(_sync_ending, stack))
        return acquired

    async def enter_async_context[T](
        self,
        manager: AbstractAsyncContextManager[T],
    ) -> T:
        stack = AsyncExitStack()
        _ = stack.enter_context(self.journal)
        acquired = await stack.enter_async_context(manager)
        self.pending.put_nowait(partial(_async_ending, stack))
        return acquired

    async def close(self, cause: BaseException | None) -> None:
        self.journal.active = cause
        while not self.pending.empty():
            release = self.pending.get_nowait()
            closing = release(self.journal.active)
            if closing is not None:
                await closing
        self._closed(cause)

    def _closed(self, cause: BaseException | None) -> None:
        raised = self.journal.active
        match (
            failures := tuple(
                self.journal.failures.get_nowait()
                for _ in range(self.journal.failures.qsize())
            ),
            cause,
        ):
            case (), FailedError() if raised is cause:
                return
            case (), _:
                if raised is not None:
                    raise raised
            case _, FailedError(error=error):
                raise _release_failure((
                    FailureError(error=error),
                    *failures,
                )) from None
            case (only,), _ if not isinstance(only, StopIteration):
                raise only
            case _:
                raise _release_failure(failures) from None


def _sync_ending(
    stack: ExitStack[bool | None],
    cause: BaseException | None,
) -> None:
    with stack:
        if cause is not None:
            raise cause


async def _async_ending(
    stack: AsyncExitStack[bool | None],
    cause: BaseException | None,
) -> None:
    async with stack:
        if cause is not None:
            raise cause


def _release_failure(
    failures: Sequence[BaseException],
) -> BaseExceptionGroup[BaseException]:
    return BaseExceptionGroup("scope releases failed", failures)


@final
@stateful
class Opened:
    identity: object
    releases: Releases
    forks: anyio.abc.TaskGroup


@final
class StartGate:
    __slots__: Sequence[str] = ("earliest", "seconds")

    def __init__(self, seconds: float) -> None:
        self.seconds: Final = seconds
        self.earliest: float = get_running_loop().time()


async def passed(gate: StartGate) -> None:
    now = get_running_loop().time()
    start = max(now, gate.earliest)
    gate.earliest = start + gate.seconds
    await sleep(start - now)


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


async def rerun[T, E](
    work: Awaitable[Result[T, E]],
    /,
    *,
    delays: Callable[[], Iterator[Awaitable[Result[float, Never]]]],
    again: Callable[[Result[T, E]], bool],
) -> Result[T, E]:
    def pauses() -> Iterator[Awaitable[Result[float, Never]]]:
        yield from delays()

    budget = pauses()
    while True:
        found = await work
        if not again(found):
            return found
        match next(budget, None):
            case None:
                return found
            case delay:
                await sleep(value(await delay))


async def before_deadline[T, F](
    work: Awaitable[T],
    *,
    seconds: float,
    otherwise: F,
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
    scope: Opened,
    *,
    found: Awaitable[Result[T, E]],
) -> Result[T, E]:
    with current_scope.set(scope):
        return await found


def scope_work[T, E](
    found: Awaitable[Result[T, E]],
) -> Callable[[], Awaitable[Result[T, E]]]:
    return partial(released_after, partial(within, found=found))


async def ran[T, E](found: Awaitable[Result[T, E]]) -> Result[T, E]:
    return await found


async def check_cancellation() -> None:
    await checkpoint_if_cancelled()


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
    releases: Releases,
) -> Result[T, E]:
    async with task_group() as forks:
        result = await work(
            Opened(identity=object(), releases=releases, forks=forks)
        )
        await check_cancellation()
        forks.cancel()
        return result


async def released_after[T, E](
    work: Callable[[Opened], Awaitable[Result[T, E]]],
) -> Result[T, E]:
    releases = Releases(pending=LifoQueue(), journal=_ReleaseJournal())
    try:
        found = await _running(work, releases=releases)
    except BaseException as crash:
        await finalized(releases.close(crash))
        raise
    cause = FailedError(error=found.error) if isinstance(found, Err) else None
    await finalized(releases.close(cause))
    return found


def run_with_clock[T](
    work: Callable[[], Awaitable[T]],
    *,
    loop: Callable[[], AbstractEventLoop],
) -> T:
    return anyio.run(work, backend_options={"loop_factory": loop})
