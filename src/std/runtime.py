import asyncio
from asyncio import (
    AbstractEventLoop,
    EventLoop,
    SelectorEventLoop,
    get_running_loop,
)
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from functools import partial
from os import environ
from random import SystemRandom
from selectors import DefaultSelector, SelectorKey
from typing import Final, Never, Protocol, final, overload, override
lazy from collections.abc import Callable, Mapping, Sequence

from std.collections import FrozenOrderedDict
from std.effect import Clock, Effect, Environment, Random
from std.record import error
from std.result import Ok, Result
from std.schedule import RandomPort


@final
@error
class NestedRunError(Exception):
    @override
    def __str__(self) -> str:
        return (
            "run was called while an event loop is already running. run"
            " belongs at the program's edge: return the effect and let the"
            " outer run await it."
        )


class Timekeeper(Protocol):
    def now(self) -> datetime: ...

    def loop(self, *, threads: int | None) -> AbstractEventLoop: ...


@final
class SystemClock(Timekeeper):
    __slots__: Sequence[str] = ()

    @override
    def now(self) -> datetime:
        return datetime.now(UTC)

    @override
    def loop(self, *, threads: int | None) -> AbstractEventLoop:
        made = EventLoop()
        if threads is not None:
            made.set_default_executor(
                ThreadPoolExecutor(
                    max_workers=threads, thread_name_prefix="asyncio"
                )
            )
        return made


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

    def finished(self) -> None:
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
class _CountingExecutor(ThreadPoolExecutor):
    def __init__(
        self,
        time: _VirtualTime,
        loop: AbstractEventLoop,
        /,
        *,
        threads: int | None,
    ) -> None:
        super().__init__(max_workers=threads, thread_name_prefix="asyncio")
        self._time: Final[_VirtualTime] = time
        self._loop: Final[AbstractEventLoop] = loop

    @override
    def submit[**P, T](
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[T]:
        relayed: Future[T] = Future()
        running = super().submit(fn, *args, **kwargs)
        self._time.started()
        running.add_done_callback(partial(self._relay, relayed=relayed))
        relayed.add_done_callback(partial(_cancel_unstarted, running=running))
        return relayed

    def _relay[T](self, ran: Future[T], *, relayed: Future[T]) -> None:
        if ran.cancelled():
            _ = relayed.cancel()
        elif relayed.set_running_or_notify_cancel():
            _copy_outcome(ran, into=relayed)
        _ = self._loop.call_soon_threadsafe(self._time.finished)


def _copy_outcome[T](ran: Future[T], *, into: Future[T]) -> None:
    error = ran.exception()
    if error is None:
        into.set_result(ran.result())
    else:
        into.set_exception(error)


def _cancel_unstarted[T](relayed: Future[T], *, running: Future[T]) -> None:
    if relayed.cancelled():
        _ = running.cancel()


@final
class _VirtualLoop(SelectorEventLoop):
    def __init__(self, time: _VirtualTime, /, *, threads: int | None) -> None:
        super().__init__(_AdvancingSelector(time))
        self._virtual_time: Final[_VirtualTime] = time
        self.set_default_executor(
            _CountingExecutor(time, self, threads=threads)
        )

    @override
    def time(self) -> float:
        return self._virtual_time.seconds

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
    def loop(self, *, threads: int | None) -> AbstractEventLoop:
        return _VirtualLoop(self._time, threads=threads)


_system_clock: Final = SystemClock()
_system_random: Final = SystemRandom()


def _refuse_nested_run() -> None:
    try:
        _ = get_running_loop()
    except RuntimeError:
        return
    raise NestedRunError


async def _ran[T, E](found: Effect[T, E]) -> Result[T, E]:
    return await found


@overload
def run[T](
    found: Effect[T, Never, Clock | Random | Environment],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
    threads: int | None = None,
    environment: Mapping[str, str] = environ,
) -> Ok[T]: ...


@overload
def run[T, E](
    found: Effect[T, E, Clock | Random | Environment],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
    threads: int | None = None,
    environment: Mapping[str, str] = environ,
) -> Result[T, E]: ...


def run[T, E](
    found: Effect[T, E, Clock | Random | Environment],
    *,
    clock: Timekeeper = _system_clock,
    random: RandomPort = _system_random,
    threads: int | None = None,
    environment: Mapping[str, str] = environ,
) -> Result[T, E]:
    _refuse_nested_run()
    services = (
        Clock.provides(clock)
        & Random.provides(random)
        & Environment.provides(environment)
    )
    return asyncio.run(
        _ran(services.provide(found)),
        loop_factory=partial(clock.loop, threads=threads),
    )


_no_codes: Final[FrozenOrderedDict[type, int]] = FrozenOrderedDict()


def exit_status(
    found: Result[object, object],
    /,
    *,
    codes: Mapping[type, int] = _no_codes,
    otherwise: int = 1,
) -> int:
    match found:
        case Ok():
            return 0
        case _:
            return next(
                (
                    code
                    for kind, code in codes.items()
                    if isinstance(found.error, kind)
                ),
                otherwise,
            )
