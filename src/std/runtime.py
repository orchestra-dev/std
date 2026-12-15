from asyncio import (
    AbstractEventLoop,
    EventLoop,
    SelectorEventLoop,
    get_running_loop,
)
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from functools import partial
from os import environ
from random import SystemRandom
from selectors import DefaultSelector, SelectorKey
from typing import Final, Never, Protocol, final, overload, override
lazy from collections.abc import Generator, Mapping, Sequence

from std import _workers
from std._cores import held_slots
from std._placement import in_worker
from std._reads import with_read_budget
from std._scope import clock_work, run_with_clock
from std.collections import FrozenOrderedDict
from std.effect import Clock, Effect, Environment, Random, Scope, scoped
from std.record import error
from std.result import Ok, Result
from std.schedule import RandomPort

RemoteStepError: Final = _workers.RemoteStepError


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


def _refuse_nested_run() -> None:
    if in_worker.get():
        raise NestedRunError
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


def _require_effect(found: object) -> None:
    if not isinstance(found, Effect):
        raise _ExpectedEffectError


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
        _require_effect(found)
        _refuse_below_one(core_limit)
        _refuse_nested_run()
        services = (
            Clock.provides(clock)
            & Random.provides(random)
            & Environment.provides(environment)
        )
        work = _workers.ran_on_cores(
            services.provide(scoped(found)), limit=core_limit
        )
        with clock_work.set(
            clock.real_work if isinstance(clock, TestClock) else nullcontext
        ):
            return run_with_clock(
                partial(with_read_budget, work), loop=clock.loop
            )

    # Python reflects plan > run to run.__lt__(plan).
    __lt__ = __call__


run: Final = _Run()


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
