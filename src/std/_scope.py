from asyncio import Future, Queue, TaskGroup, get_running_loop, sleep
from contextlib import AsyncExitStack
from contextvars import ContextVar
from typing import Final, Never, Protocol, final
lazy from collections.abc import Awaitable, Callable, Sequence

from std.collections import FrozenOrderedDict
from std.record import error
from std.result import Err, Result


@final
@error
class FailedError(Exception):
    error: object


@final
class Opened:
    __slots__: Sequence[str] = ("forks", "releases")

    def __init__(
        self, *, releases: AsyncExitStack[bool | None], forks: TaskGroup
    ) -> None:
        self.releases: Final = releases
        self.forks: Final = forks


@final
class StartGate:
    __slots__: Sequence[str] = ("earliest", "seconds")

    def __init__(self, *, seconds: float, earliest: Queue[float]) -> None:
        self.seconds: Final = seconds
        self.earliest: Final = earliest


async def passed(gate: StartGate) -> None:
    now = get_running_loop().time()
    start = max(now, gate.earliest.get_nowait())
    gate.earliest.put_nowait(start + gate.seconds)
    await sleep(start - now)


def start_gate(seconds: float) -> StartGate:
    earliest = Queue[float](maxsize=1)
    earliest.put_nowait(get_running_loop().time())
    return StartGate(seconds=seconds, earliest=earliest)


class Placing(Protocol):
    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T]
    ) -> Awaitable[T] | None: ...


no_attributes: Final[FrozenOrderedDict[str, Never]] = FrozenOrderedDict()
current_scope: Final[ContextVar[Opened]] = ContextVar("current_scope")
placement: Final[ContextVar[Placing | None]] = ContextVar(
    "placement", default=None
)
off_the_loop: Final[ContextVar[bool]] = ContextVar(
    "off_the_loop", default=False
)


def placed_call[A, T](
    given: A, /, *, step: Callable[[A], T]
) -> Awaitable[T] | None:
    placing = placement.get()
    return placing.placed(given, step=step) if placing is not None else None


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
