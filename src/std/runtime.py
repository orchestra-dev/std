import asyncio
from asyncio import AbstractEventLoop, EventLoop, Future, SelectorEventLoop
from datetime import UTC, datetime, timedelta
from random import SystemRandom
from selectors import DefaultSelector, SelectorKey
from typing import Final, Never, Protocol, final, overload, override
lazy from collections.abc import Callable, Sequence
lazy from concurrent.futures import Executor

from std.effect import Clock, Effect, Random
from std.random import RandomPort
from std.result import Ok, Result


class Timekeeper(Protocol):
    def now(self) -> datetime: ...

    def loop(self) -> AbstractEventLoop: ...


@final
class SystemClock(Timekeeper):
    __slots__: Sequence[str] = ()

    @override
    def now(self) -> datetime:
        return datetime.now(UTC)

    @override
    def loop(self) -> AbstractEventLoop:
        return EventLoop()


@final
class _VirtualTime:
    __slots__: Sequence[str] = ("seconds", "working")

    def __init__(self) -> None:
        self.seconds: float = 0
        self.working: int = 0

    def advance(self, seconds: float) -> None:
        self.seconds += seconds

    def started(self) -> None:
        self.working += 1

    def finished(self, _work: object = None) -> None:
        self.working -= 1


@final
class _AdvancingSelector(DefaultSelector):
    def __init__(self, time: _VirtualTime, /) -> None:
        super().__init__()
        self._time: Final[_VirtualTime] = time

    @override
    def select(
        self, timeout: float | None = None
    ) -> list[tuple[SelectorKey, int]]:
        if timeout is None or self._time.working:
            return super().select(timeout)
        ready = super().select(0)
        if not ready:
            self._time.advance(timeout)
        return ready


@final
class _VirtualLoop(SelectorEventLoop):
    def __init__(self, time: _VirtualTime, /) -> None:
        super().__init__(_AdvancingSelector(time))
        self._virtual_time: Final[_VirtualTime] = time

    @override
    def time(self) -> float:
        return self._virtual_time.seconds

    @override
    def run_in_executor[*Ts, T](
        self, executor: Executor | None, func: Callable[[*Ts], T], *args: *Ts
    ) -> Future[T]:
        running = super().run_in_executor(executor, func, *args)
        self._virtual_time.started()
        running.add_done_callback(self._virtual_time.finished)
        return running

    @override
    async def shutdown_default_executor(
        self, timeout: float | None = None
    ) -> None:
        self._virtual_time.started()
        try:
            await super().shutdown_default_executor(timeout)
        finally:
            self._virtual_time.finished()


_first_of_2026: Final = datetime(2026, 1, 1, tzinfo=UTC)


@final
class TestClock(Timekeeper):
    __test__: Final = False
    __slots__: Sequence[str] = ("_start", "_time")

    def __init__(self, *, start: datetime = _first_of_2026) -> None:
        self._start: Final[datetime] = start
        self._time: Final[_VirtualTime] = _VirtualTime()

    @override
    def now(self) -> datetime:
        return self._start + timedelta(seconds=self._time.seconds)

    @override
    def loop(self) -> AbstractEventLoop:
        return _VirtualLoop(self._time)


_system_clock: Final = SystemClock()
_system_random: Final = SystemRandom()


async def _ran[T, E](found: Effect[T, E]) -> Result[T, E]:
    return await found


@overload
def run[T](
    found: Effect[T, Never, Clock | Random],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
) -> Ok[T]: ...


@overload
def run[T, E](
    found: Effect[T, E, Clock | Random],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
) -> Result[T, E]: ...


def run[T, E](
    found: Effect[T, E, Clock | Random],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
) -> Result[T, E]:
    services = Clock.provides(clock) & Random.provides(random)
    return asyncio.run(_ran(services.provide(found)), loop_factory=clock.loop)
