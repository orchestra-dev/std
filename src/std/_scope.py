from asyncio import Future, Queue, TaskGroup, get_running_loop, sleep
from contextlib import AsyncExitStack
from contextvars import ContextVar
from typing import Final, Never, final
lazy from collections.abc import Awaitable, Callable

from std.collections import FrozenOrderedDict
from std.record import error, record
from std.result import Err, Result


@final
@error
class FailedError(Exception):
    error: object


@final
@record
class Opened:
    releases: AsyncExitStack[bool | None]
    forks: TaskGroup


@final
@record
class StartGate:
    seconds: float
    earliest: Queue[float]

    async def passed(self) -> None:
        now = get_running_loop().time()
        start = max(now, self.earliest.get_nowait())
        self.earliest.put_nowait(start + self.seconds)
        await sleep(start - now)


def start_gate(seconds: float) -> StartGate:
    earliest = Queue[float](maxsize=1)
    earliest.put_nowait(get_running_loop().time())
    return StartGate(seconds=seconds, earliest=earliest)


no_attributes: Final[FrozenOrderedDict[str, Never]] = FrozenOrderedDict()
current_scope: Final[ContextVar[Opened]] = ContextVar("current_scope")


def first_crash(crashed: BaseExceptionGroup[BaseException]) -> BaseException:
    first, *others = crashed.exceptions
    for other in others:
        first.add_note(f"raised alongside {other!r}")
    return first


async def within[T, E](
    scope: Opened, *, found: Awaitable[Result[T, E]]
) -> Result[T, E]:
    token = current_scope.set(scope)
    try:
        return await found
    finally:
        current_scope.reset(token)


async def ran[T, E](found: Awaitable[Result[T, E]]) -> Result[T, E]:
    return await found


async def _opened_and_released[T, E](
    work: Callable[[Opened], Awaitable[Result[T, E]]],
    *,
    ended: Future[Result[T, E]],
) -> BaseException | None:
    try:
        async with TaskGroup() as forks, AsyncExitStack() as releases:
            ended.set_result(await work(Opened(releases=releases, forks=forks)))
            if isinstance(failure := ended.result(), Err):
                raise FailedError(error=failure.error)
    except BaseExceptionGroup as crashed:
        return first_crash(crashed)
    return None


async def released_after[T, E](
    work: Callable[[Opened], Awaitable[Result[T, E]]],
) -> Result[T, E]:
    ended: Future[Result[T, E]] = get_running_loop().create_future()
    if not isinstance(
        crash := await _opened_and_released(work, ended=ended),
        FailedError | None,
    ):
        raise crash
    return ended.result()
