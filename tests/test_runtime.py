import asyncio
import concurrent.futures
import time
from asyncio import (
    CancelledError,
    Event,
    Future,
    TaskGroup,
    get_running_loop,
    sleep,
    wait_for,
)
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from enum import Enum
from functools import partial
from gc import collect
from os import close, environ, pipe
from pathlib import Path
from random import SystemRandom
from typing import Final, Never, assert_type, final
from warnings import catch_warnings, simplefilter
lazy from asyncio import AbstractEventLoop

import pytest

from std import blocking
from std.effect import (
    Cancelled,
    Clock,
    ClockPort,
    Effect,
    Ending,
    Environment,
    Random,
    RandomPort,
    Scope,
    TimedOut,
    Unset,
    effect,
    settled,
    variable,
)
from std.files import temp_directory
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import (
    NestedRunError,
    SystemClock,
    TestClock,
    exit_status,
    run,
    run_async,
)
from std.stream import each
from tests.test_effect import blocked_worker

type Counted = Ok[int]
type Parsed = Result[int, str]


@effect
async def counted(text: str) -> Result[int, Never]:
    size = len(text)
    return await sleep(0, Ok(size))


@effect
async def parsed(text: str) -> Result[int, str]:
    if text.isdigit():
        number = int(text)
        return await sleep(0, Ok(number))
    return await sleep(0, Err(f"{text} is no number"))


def test_an_effect_that_cannot_fail_gives_its_value() -> None:
    found = counted("four") > run
    _ = assert_type(found, Counted)
    assert found.value == len("four")


def test_an_effect_that_can_fail_gives_a_result() -> None:
    found = parsed("x") > run(core_limit=1)
    _ = assert_type(found, Parsed)
    assert (found, parsed("12") > run) == (Err("x is no number"), Ok(12))


@final
@record
class FixedRandom:
    drawn: float

    def random(self) -> float:
        return self.drawn


def now(clock: ClockPort) -> datetime:
    return clock.now()


def drawn(numbers: RandomPort) -> float:
    return numbers.random()


new_year: Final = datetime(2026, 1, 1, tzinfo=UTC)


def test_run_provides_the_clock_and_random_it_is_given() -> None:
    clock = TestClock(start=new_year)
    found = Clock.need() >> now & (Random.need() >> drawn) > run(
        clock=clock,
        random=FixedRandom(drawn=0.25),
    )
    assert found == Ok((new_year, 0.25))


type Defaults = Ok[tuple[ClockPort, RandomPort]]


def test_run_provides_the_system_clock_and_random_by_default() -> None:
    found = Clock.need() & Random.need() > run
    _ = assert_type(found, Defaults)
    clock, numbers = found.value
    assert (type(clock), type(numbers)) == (SystemClock, SystemRandom)


def test_a_test_clock_starts_at_the_new_year() -> None:
    assert TestClock().now() == new_year


@effect
async def stalled() -> Result[int, str]:
    return await sleep(3600, Ok(0))


def test_a_test_clock_runs_timers_on_virtual_time() -> None:
    clock = TestClock()
    assert (stalled().limited(seconds=3600) > run(clock=clock)) == Err(
        TimedOut(seconds=3600)
    )
    assert clock.now() == new_year + timedelta(hours=1)


def test_virtual_time_follows_the_clock_across_runs() -> None:
    first, second = TestClock(), TestClock()
    for clock in (first, second, first):
        assert (stalled() > run(clock=clock)) == Ok(0)
    assert (first.now(), second.now()) == (
        new_year + timedelta(hours=2),
        new_year + timedelta(hours=1),
    )


def test_a_test_clock_holds_time_while_blocking_work_runs() -> None:
    clock = TestClock()
    pause = blocking.call(partial(time.sleep, 0.05)).limited(seconds=0.01)
    assert (pause > run(clock=clock)) == Ok(None)
    assert clock.now() == new_year


def _set(ready: Future[None]) -> None:
    ready.set_result(None)


@effect
async def read_from_a_silent_pipe() -> Result[None, Never]:
    reading, writing = pipe()
    loop = get_running_loop()
    ready: Future[None] = loop.create_future()
    loop.add_reader(reading, _set, ready)
    try:
        await ready
    finally:
        _ = loop.remove_reader(reading)
        close(reading)
        close(writing)
    return Ok(None)


def test_a_test_clock_runs_timers_while_a_reader_waits() -> None:
    waiting = read_from_a_silent_pipe().limited(seconds=1)
    assert (waiting > run(clock=TestClock())) == Err(TimedOut(seconds=1))


def nested(_: int) -> Ok[int]:
    return settled(Ok(2)) > run


def test_run_under_a_running_loop_points_to_the_outer_run() -> None:
    with pytest.raises(NestedRunError, match="already running") as raised:
        _ = settled(Ok(1)) >> nested > run
    assert "outer run" in str(raised.value)


def test_run_under_a_running_loop_leaves_no_coroutine_unawaited() -> None:
    with catch_warnings(record=True) as caught:
        simplefilter("always")
        with suppress(NestedRunError):
            _ = settled(Ok(1)) >> nested > run
        _ = collect()
    assert [str(warning.message) for warning in caught] == []


def squared(number: int) -> Ok[int]:
    return Ok(number * number)


@pytest.mark.parametrize("clock", [SystemClock(), TestClock()])
def test_run_with_a_core_limit_of_one_gives_the_default_results(
    clock: SystemClock | TestClock,
) -> None:
    flow = Ok(range(8)) >> each(squared, at_once=8)
    squares = Ok((0, 1, 4, 9, 16, 25, 36, 49))
    assert (flow > run(clock=clock, core_limit=1), flow > run(clock=clock)) == (
        squares,
        squares,
    )


@pytest.mark.parametrize("limit", [0, -1])
def test_run_refuses_a_core_limit_below_one(limit: int) -> None:
    with pytest.raises(ValueError, match=rf"^{limit}$"):
        _ = settled(Ok(1)) > run(core_limit=limit)


def test_run_provides_the_environment_it_is_given() -> None:
    found = variable("HOME") > run(environment={"HOME": "/x"})
    assert found == Ok("/x")


def test_run_fails_with_unset_for_a_name_missing_from_the_environment() -> None:
    found = variable("MISSING") > run(environment={})
    assert found == Err(Unset(name="MISSING"))


def test_run_reads_the_process_environment_by_default() -> None:
    assert (variable("PATH") > run) == Ok(environ.get("PATH"))


def test_an_inner_environment_wins_over_the_one_run_provides() -> None:
    inner = Environment.provides({"X": "inner"}).provide(variable("X"))
    assert (inner > run(environment={"X": "outer"})) == Ok("inner")


def test_a_server_started_by_run_awaits_work_in_its_handlers() -> None:
    @effect
    async def serve() -> Result[str, Unset]:
        async with TaskGroup() as requests:
            request = requests.create_task(handler())
        return request.result()

    async def handler() -> Result[str, Unset]:
        return await variable("PROFILE")

    assert (serve() > run(environment={"PROFILE": "lint"})) == Ok("lint")


def test_an_external_host_keeps_its_loop_and_gets_runtime_services() -> None:
    @effect
    async def loop() -> Ok[AbstractEventLoop]:
        loop = get_running_loop()
        return await sleep(0, Ok(loop))

    async def request(profile: str) -> None:
        work = (variable("PROFILE") & loop()) & (Random.need() >> drawn)
        terminal = run_async(
            environment={"PROFILE": profile},
            random=FixedRandom(drawn=0.25),
            core_limit=1,
        )
        found = await (work > terminal)
        assert found == Ok(((profile, get_running_loop()), 0.25))

    async def host() -> None:
        async with TaskGroup() as requests:
            _ = requests.create_task(request("lint"))
            _ = requests.create_task(request("build"))
        defaults = await (Clock.need() & Random.need() > run_async)
        _ = assert_type(defaults, Defaults)
        clock, numbers = defaults.value
        assert (type(clock), type(numbers)) == (SystemClock, SystemRandom)
        with pytest.raises(LookupError):
            _ = await Environment.need()

    asyncio.run(host())


def test_an_external_host_receives_the_result_after_scope_cleanup(
    tmp_path: Path,
) -> None:
    def refused(directory: Path) -> Result[int, str]:
        assert directory.is_dir()
        return Err("refused")

    async def host() -> None:
        directory = temp_directory(inside=tmp_path)
        success = await (directory > run_async)
        _ = assert_type(success, Result[Path, OSError])
        assert isinstance(success, Ok)
        assert not success.value.exists()
        failure = await (directory >> refused > run_async)
        _ = assert_type(failure, Result[int, OSError | str])
        assert failure == Err("refused")

    asyncio.run(host())
    assert not tuple(tmp_path.iterdir())


def test_the_async_entry_rejects_a_nested_runtime_and_invalid_limits() -> None:
    @effect
    async def nested_entry() -> Ok[int]:
        return await (counted("test") > run_async)

    async def host() -> None:
        with pytest.raises(NestedRunError):
            _ = await (nested_entry() > run_async)
        with pytest.raises(NestedRunError):
            _ = counted("test") > run
        with pytest.raises(ValueError, match=r"^0$"):
            _ = await (counted("test") > run_async(core_limit=0))

    with pytest.raises(NestedRunError):
        _ = nested_entry() > run
    asyncio.run(host())


def test_an_external_host_observes_cancellation_from_the_effect() -> None:
    @effect
    async def interrupted() -> Ok[None]:
        await sleep(0)
        raise CancelledError

    with pytest.raises(CancelledError):
        _ = asyncio.run(interrupted() > run_async)


def blocked_request(
    acquiring: Event,
    *,
    acquired: Event,
    proceed: concurrent.futures.Future[None],
    released: Future[Ending],
) -> Effect[None, Never, Scope]:
    start = partial(
        blocked_worker,
        get_running_loop(),
        started=acquiring,
        proceed=proceed,
        problem=None,
    )

    @effect
    async def release(_: None, ending: Ending) -> Ok[None]:
        await sleep(0)
        released.set_result(ending)
        return Ok(None)

    @effect
    async def waiting() -> Ok[None]:
        _ = await Event().wait()
        return Ok(None)

    def hold(_resource: None) -> Effect[None]:
        acquired.set()
        return waiting()

    return blocking.call(start).released(by=release) >> hold


class During(Enum):
    ACQUISITION = "the resource is being acquired"
    HOLD = "the resource is held"


async def cancel_request(during: During) -> Ending:
    acquiring, acquired = Event(), Event()
    proceed = concurrent.futures.Future[None]()
    released = Future[Ending]()
    work = blocked_request(
        acquiring, acquired=acquired, proceed=proceed, released=released
    )
    if during is During.HOLD:
        proceed.set_result(None)
    async with TaskGroup() as requests:
        task = requests.create_task(work > run_async)
        _ = await (
            acquiring if during is During.ACQUISITION else acquired
        ).wait()
        _ = task.cancel()
        await sleep(0)
        if during is During.ACQUISITION:
            proceed.set_result(None)
        with pytest.raises(CancelledError):
            _ = await task
    assert acquired.is_set() is (during is During.HOLD)
    return released.result()


@pytest.mark.parametrize("during", During)
def test_host_cancellation_waits_for_release(during: During) -> None:
    request = cancel_request(during)
    assert asyncio.run(wait_for(request, timeout=10)) == Cancelled()


@final
@record
class Refused:
    reason: str


def test_exit_status_of_a_success_is_zero() -> None:
    assert exit_status(Ok(1), codes={Refused: 2}) == 0


def test_exit_status_of_a_failure_is_the_code_of_its_kind() -> None:
    assert exit_status(Err(Refused(reason="no")), codes={Refused: 2}) == 2


def test_exit_status_of_an_unlisted_failure_is_one() -> None:
    assert exit_status(Err("lost"), codes={Refused: 2}) == 1


def test_exit_status_of_an_unlisted_failure_is_otherwise_when_given() -> None:
    assert exit_status(Err("lost"), otherwise=70) == 70


def test_exit_status_takes_the_first_kind_in_order_that_matches() -> None:
    codes = {OSError: 3, FileNotFoundError: 4}
    missing = FileNotFoundError("x")
    assert exit_status(Err(missing), codes=codes) == 3
