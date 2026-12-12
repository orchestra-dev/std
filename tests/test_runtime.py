import time
from asyncio import sleep
from datetime import UTC, datetime, timedelta
from functools import partial
from random import SystemRandom
from typing import Final, Never, assert_type, final

from std.effect import Clock, ClockPort, Random, TimedOut, attempted, effect
from std.random import RandomPort
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import SystemClock, TestClock, run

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
    blocking = attempted(partial(time.sleep, 0.05)).limited(seconds=0.01)
    assert run(blocking, clock=clock) == Ok(None)
    assert clock.now() == new_year
