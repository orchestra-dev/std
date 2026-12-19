from asyncio import Queue, sleep
from copy import copy
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import islice
from random import Random
from typing import Final, final
lazy from collections.abc import Iterator

from hypothesis import given, strategies

from std.collections import FrozenList
from std.effect import Clock, ClockPort, effect, retry
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import (
    Both,
    Capped,
    Either,
    Exponential,
    Jittered,
    Linear,
    Schedule,
    Spaced,
    Then,
    Times,
    cap,
    jitter,
    take,
    then,
)

new_year: Final = datetime(2026, 1, 1, tzinfo=UTC)


@final
@record
class FixedRandom:
    drawn: float

    def random(self) -> float:
        return self.drawn


def first(schedule: Schedule, count: int) -> FrozenList[float]:
    delays = schedule.delays(FixedRandom(drawn=0.5))
    return FrozenList(islice(delays, count))


def test_spaced_waits_the_same_seconds_every_time() -> None:
    assert first(Spaced(seconds=5), 3) == FrozenList((5, 5, 5))


def test_linear_backoff_uses_the_retry_number_then_respects_the_cap() -> None:
    backoff = Linear(seconds=0.5) >> cap(seconds=1.75) >> take(5)
    assert first(backoff, 6) == FrozenList((0.5, 1, 1.5, 1.75, 1.75))


def test_exponential_multiplies_its_delay_by_its_factor() -> None:
    assert (
        first(Exponential(seconds=1), 4),
        first(Exponential(seconds=1, factor=3), 3),
    ) == (FrozenList((1, 2, 4, 8)), FrozenList((1, 3, 9)))


def test_times_runs_out_after_its_count_without_waiting() -> None:
    assert first(Times(count=2), 5) == FrozenList((0, 0))


def test_both_continue_while_both_do_with_the_longer_delay() -> None:
    assert first(Exponential(seconds=1) & Times(count=3), 5) == FrozenList((
        1,
        2,
        4,
    ))


def test_either_continues_while_either_does_with_the_shorter_delay() -> None:
    assert first(Spaced(seconds=5) | Times(count=2), 4) == FrozenList((
        0,
        0,
        5,
        5,
    ))


def test_then_follows_the_first_schedule_with_the_other() -> None:
    assert first(Times(count=2) >> then(Spaced(seconds=3)), 4) == FrozenList((
        0,
        0,
        3,
        3,
    ))


def test_capped_waits_no_longer_than_its_seconds() -> None:
    assert first(Exponential(seconds=1) >> cap(seconds=3), 4) == FrozenList((
        1,
        2,
        3,
        3,
    ))


def test_jittered_scales_each_delay_by_eighty_to_a_hundred_twenty_percent() -> (
    None
):
    jittered = Spaced(seconds=10) >> jitter
    assert FrozenList(
        round(next(jittered.delays(FixedRandom(drawn=drawn))), 9)
        for drawn in (0, 0.5, 1)
    ) == FrozenList((8, 10, 12))


def test_operators_build_the_records() -> None:
    spaced = Spaced(seconds=1)
    times = Times(count=2)
    assert (
        spaced & times,
        spaced | times,
        spaced >> then(times),
        spaced >> cap(seconds=3),
        spaced >> jitter,
    ) == (
        Both(left=spaced, right=times),
        Either(left=spaced, right=times),
        Then(first=spaced, then=times),
        Capped(schedule=spaced, seconds=3),
        Jittered(schedule=spaced),
    )


@effect
async def refused() -> Result[int, str]:
    return await sleep(0, Err("refused"))


def test_retry_backs_off_on_virtual_time() -> None:
    clock = TestClock()
    backoff = Exponential(seconds=1) >> take(3)
    assert run(refused() >> retry(backoff), clock=clock) == Err("refused")
    assert clock.now() == new_year + timedelta(seconds=7)


@given(strategies.randoms())
def test_jitter_is_reproducible_with_a_seeded_random(seeded: Random) -> None:
    clock = TestClock()
    jittered = Spaced(seconds=10) >> jitter >> take(3)
    waited = sum(jittered.delays(copy(seeded)))
    assert run(refused() >> retry(jittered), clock=clock, random=seeded) == Err(
        "refused"
    )
    assert clock.now() == new_year + timedelta(seconds=waited)


def stamped(clock: ClockPort, *, stamps: Queue[datetime]) -> None:
    return stamps.put_nowait(clock.now())


def test_repeated_runs_again_on_its_schedule() -> None:
    stamps = Queue[datetime]()
    every_minute = Spaced(seconds=60) >> take(2)
    found = Clock.need() >> partial(stamped, stamps=stamps)
    assert run(found.repeated(every_minute), clock=TestClock()) == Ok(None)
    assert FrozenList(
        stamps.get_nowait() for _ in range(stamps.qsize())
    ) == FrozenList(new_year + timedelta(minutes=n) for n in range(3))


@effect
async def replayed(outcomes: Iterator[Result[int, str]]) -> Result[int, str]:
    return await sleep(0, next(outcomes))


def test_repeated_gives_the_last_value_when_its_schedule_runs_out() -> None:
    outcomes = iter((Ok(1), Ok(2), Ok(3), Ok(4)))
    assert (
        run(replayed(outcomes).repeated(Times(count=2))),
        FrozenList(outcomes),
    ) == (Ok(3), FrozenList((Ok(4),)))


def test_repeated_stops_at_the_first_failure() -> None:
    outcomes = iter((Ok(1), Err("x"), Ok(3)))
    assert (
        run(replayed(outcomes).repeated(Times(count=5))),
        FrozenList(outcomes),
    ) == (Err("x"), FrozenList((Ok(3),)))
