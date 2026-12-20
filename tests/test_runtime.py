import time
from asyncio import Future, get_running_loop, sleep
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from functools import partial
from gc import collect
from os import close, environ, pipe
from random import SystemRandom
from typing import Final, Never, assert_type, final
from warnings import catch_warnings, simplefilter

import pytest

from std import _blocking
from std.effect import (
    Clock,
    ClockPort,
    Environment,
    Random,
    TimedOut,
    Unset,
    effect,
    settled,
    variable,
)
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import NestedRunError, SystemClock, TestClock, exit_status, run
from std.schedule import RandomPort
from std.stream import each

type Counted = Ok[int]
type Parsed = Result[int, str]


@effect
async def counted(text: str) -> Result[int, Never]:
    return await sleep(0, Ok(len(text)))


@effect
async def parsed(text: str) -> Result[int, str]:
    if text.isdigit():
        return await sleep(0, Ok(int(text)))
    return await sleep(0, Err(f"{text} is no number"))


def test_an_effect_that_cannot_fail_gives_its_value() -> None:
    found = run(counted("four"))
    _ = assert_type(found, Counted)
    assert found.value == len("four")


def test_an_effect_that_can_fail_gives_a_result() -> None:
    found = run(parsed("x"))
    _ = assert_type(found, Parsed)
    assert (found, run(parsed("12"))) == (Err("x is no number"), Ok(12))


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
    found = run(
        Clock.need() >> now & (Random.need() >> drawn),
        clock=clock,
        random=FixedRandom(drawn=0.25),
    )
    assert found == Ok((new_year, 0.25))


type Defaults = Ok[tuple[ClockPort, RandomPort]]


def test_run_provides_the_system_clock_and_random_by_default() -> None:
    found = run(Clock.need() & Random.need())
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
    assert run(stalled().limited(seconds=3600), clock=clock) == Err(
        TimedOut(seconds=3600)
    )
    assert clock.now() == new_year + timedelta(hours=1)


def test_a_test_clock_holds_time_while_blocking_work_runs() -> None:
    clock = TestClock()
    blocking = _blocking.call(partial(time.sleep, 0.05)).limited(seconds=0.01)
    assert run(blocking, clock=clock) == Ok(None)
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
    assert run(waiting, clock=TestClock()) == Err(TimedOut(seconds=1))


def nested(_: int) -> Ok[int]:
    return run(settled(Ok(2)))


def test_run_under_a_running_loop_points_to_the_outer_run() -> None:
    with pytest.raises(NestedRunError, match="already running") as raised:
        _ = run(settled(Ok(1)) >> nested)
    assert "outer run" in str(raised.value)


def test_run_under_a_running_loop_leaves_no_coroutine_unawaited() -> None:
    with catch_warnings(record=True) as caught:
        simplefilter("always")
        with suppress(NestedRunError):
            _ = run(settled(Ok(1)) >> nested)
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
    assert (run(flow, clock=clock, core_limit=1), run(flow, clock=clock)) == (
        squares,
        squares,
    )


@pytest.mark.parametrize("limit", [0, -1])
def test_run_refuses_a_core_limit_below_one(limit: int) -> None:
    with pytest.raises(ValueError, match=rf"^{limit}$"):
        _ = run(settled(Ok(1)), core_limit=limit)


def test_run_provides_the_environment_it_is_given() -> None:
    found = run(variable("HOME"), environment={"HOME": "/x"})
    assert found == Ok("/x")


def test_run_fails_with_unset_for_a_name_missing_from_the_environment() -> None:
    found = run(variable("MISSING"), environment={})
    assert found == Err(Unset(name="MISSING"))


def test_run_reads_the_process_environment_by_default() -> None:
    assert run(variable("PATH")) == Ok(environ.get("PATH"))


def test_an_inner_environment_wins_over_the_one_run_provides() -> None:
    inner = Environment.provides({"X": "inner"}).provide(variable("X"))
    assert run(inner, environment={"X": "outer"}) == Ok("inner")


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
    assert exit_status(Err(FileNotFoundError("x")), codes=codes) == 3
