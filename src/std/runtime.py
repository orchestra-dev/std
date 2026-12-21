from asyncio import (
    AbstractEventLoop,
    CancelledError,
    EventLoop,
    SelectorEventLoop,
    get_running_loop,
)
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from functools import partial
from os import environ
from random import SystemRandom
from selectors import DefaultSelector, SelectorKey
from typing import Final, Never, Protocol, final, overload, override
lazy from collections.abc import Generator, Mapping, Sequence

from std import _subscription, _workers
from std._cores import held_slots
from std._placement import in_worker
from std._scope import clock_work, run_with_clock, task_group
from std.collections import FrozenOrderedDict
from std.effect import Clock, Effect, Environment, Random, RandomPort, Scope
from std.record import error
from std.result import Ok, Result

RemoteStepError: Final = _workers.RemoteStepError


@final
@error
class NestedRunError(Exception):
    @override
    def __str__(self) -> str:
        return (
            "An event loop is already running. Inside the outer run, await"
            " the effect directly. Use run_async only at an external host's"
            " entry point."
        )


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

    @contextmanager
    def real_work(self) -> Generator[None]:
        self._time.working += 1
        try:
            yield
        finally:
            self._time.working -= 1


_system_clock: Final = SystemClock()
_system_random: Final = SystemRandom()
_active: Final = ContextVar("std_runtime_active", default=False)


def _require_idle_loop() -> None:
    try:
        _ = get_running_loop()
    except RuntimeError:
        return
    raise NestedRunError


def _refuse_below_one(bound: int | None) -> None:
    if bound is not None and bound < 1:
        raise ValueError(bound)


type _RuntimeServices = Clock | Random | Environment | Scope


@final
class _ExpectedEffectError(TypeError):
    @override
    def __str__(self) -> str:
        return "run requires an Effect. Consume a Stream with ^ first."


def _check_entry(found: object, *, core_limit: int | None) -> None:
    if not isinstance(found, Effect):
        raise _ExpectedEffectError
    _refuse_below_one(core_limit)
    if in_worker.get() or _active.get():
        raise NestedRunError


async def _execute[T, E](
    found: Effect[T, E, _RuntimeServices],
    *,
    clock: Timekeeper,
    random: RandomPort,
    environment: Mapping[str, str],
    core_limit: int | None,
) -> Result[T, E]:
    services = (
        Clock.provides(clock)
        & Random.provides(random)
        & Environment.provides(environment)
    )
    work = services.provide(_subscription.effect_scope(found))
    with _active.set(True):
        return await _workers.ran_on_cores(work, limit=core_limit)


@final
class _Run:
    @overload
    def __call__[T](
        self,
        found: Effect[T, Never, _RuntimeServices],
        *,
        clock: Timekeeper = _system_clock,
        random: RandomPort = _system_random,
        environment: Mapping[str, str] = environ,
        core_limit: int | None = None,
    ) -> Ok[T]: ...

    @overload
    def __call__[T, E](
        self,
        found: Effect[T, E, _RuntimeServices],
        *,
        clock: Timekeeper = _system_clock,
        random: RandomPort = _system_random,
        environment: Mapping[str, str] = environ,
        core_limit: int | None = None,
    ) -> Result[T, E]: ...

    def __call__[T, E](
        self,
        found: Effect[T, E, _RuntimeServices],
        *,
        clock: Timekeeper = _system_clock,
        random: RandomPort = _system_random,
        environment: Mapping[str, str] = environ,
        core_limit: int | None = None,
    ) -> Result[T, E]:
        _check_entry(found, core_limit=core_limit)
        _require_idle_loop()
        work = partial(
            _execute,
            found,
            clock=clock,
            random=random,
            environment=environment,
            core_limit=core_limit,
        )
        with clock_work.set(
            clock.real_work if isinstance(clock, TestClock) else nullcontext
        ):
            return run_with_clock(work, loop=clock.loop)

    __lt__ = __call__


run: Final = _Run()


@final
class _RunAsync:
    __slots__: Sequence[str] = ("_core_limit", "_environment", "_random")

    def __init__(
        self,
        *,
        random: RandomPort = _system_random,
        environment: Mapping[str, str] = environ,
        core_limit: int | None = None,
    ) -> None:
        self._random: Final = random
        self._environment: Final = environment
        self._core_limit: Final = core_limit

    def __call__(
        self,
        *,
        random: RandomPort = _system_random,
        environment: Mapping[str, str] = environ,
        core_limit: int | None = None,
    ) -> _RunAsync:
        return _RunAsync(
            random=random, environment=environment, core_limit=core_limit
        )

    @overload
    async def _run[T](
        self, found: Effect[T, Never, _RuntimeServices], /
    ) -> Ok[T]: ...

    @overload
    async def _run[T, E](
        self, found: Effect[T, E, _RuntimeServices], /
    ) -> Result[T, E]: ...

    async def _run[T, E](
        self, found: Effect[T, E, _RuntimeServices], /
    ) -> Result[T, E]:
        _check_entry(found, core_limit=self._core_limit)
        work = partial(
            _execute,
            found,
            clock=_system_clock,
            random=self._random,
            environment=self._environment,
            core_limit=self._core_limit,
        )
        async with task_group() as group:
            pending = group.start_soon(work)
        if pending.status is pending.Status.CANCELLED:
            raise CancelledError
        return pending.return_value

    __lt__ = _run


run_async: Final = _RunAsync()


def reserved_cores(
    *, at_most: int | None = None, wait: bool = False
) -> Effect[int, Never, Scope]:
    _refuse_below_one(at_most)
    return held_slots(at_most=at_most, wait=wait)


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
