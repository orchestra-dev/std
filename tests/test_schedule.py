from asyncio import Queue, sleep
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Final, Never, assert_type, final
lazy from collections.abc import Iterator

from std.collections import FrozenList
from std.consumers import Empty, NoMatch, collect, drain, find_where, maximum
from std.effect import Clock, ClockPort, Effect, Random, effect
from std.record import record, stateful
from std.result import Err, Ok, Result, value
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
    return value(schedule >> take(count) ^ collect() > run)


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
    jittered = Spaced(seconds=10) >> jitter >> take(1)
    sample = jittered ^ collect()
    _ = assert_type(sample, Effect[FrozenList[float], Never, Random])
    for drawn, expected in ((0, 8), (0.5, 10), (1, 12)):
        (delay,) = value(run(sample, random=FixedRandom(drawn=drawn)))
        assert round(delay, 9) == expected


def test_grouping_schedule_steps_keeps_the_delays_and_services() -> None:
    base = Linear(seconds=1)
    bounds = cap(seconds=1.5) >> take(3)
    limited = base >> bounds
    varied = jitter >> bounds
    _ = assert_type(limited, Schedule[Never])
    assert first(limited, 4) == FrozenList((1, 1.5, 1.5))
    assert not callable(jitter)
    assert not callable(bounds)
    assert not callable(varied)
    inline = base >> jitter >> cap(seconds=1.5) >> take(3)
    left = base >> (jitter >> cap(seconds=1.5)) >> take(3)
    right = base >> varied
    _ = assert_type(inline, Schedule[Random])
    _ = assert_type(left, Schedule[Random])
    _ = assert_type(right, Schedule[Random])
    assert inline == left == right
    assert run(right ^ collect(), random=FixedRandom(drawn=0)) == Ok(
        FrozenList((0.8, 1.5, 1.5))
    )


@final
@stateful
class Scripted:
    samples: Queue[float]

    def random(self) -> float:
        return self.samples.get_nowait()


def scripted(*draws: float) -> Scripted:
    samples = Queue[float]()
    for draw in draws:
        samples.put_nowait(draw)
    return Scripted(samples=samples)


def test_nested_jitter_draws_in_operand_order_before_outer_steps() -> None:
    left = Spaced(seconds=10) >> jitter
    right = Spaced(seconds=20) >> jitter
    bounded = (left & right) >> cap(seconds=21) >> jitter >> take(1)
    sample = bounded ^ collect()
    draws = scripted(0.0, 1.0, 0.5)
    assert run(sample, random=draws) == Ok(FrozenList((21.0,)))
    assert draws.samples.empty()


def test_only_the_delays_requested_by_the_consumer_draw() -> None:
    varied = Linear(seconds=1) >> jitter
    sample = varied ^ find_where(exceeds_one)
    _ = assert_type(sample, Effect[float, NoMatch, Random])
    draws = scripted(0.5, 0.5, 0.5)
    clock = TestClock()
    start = clock.now()
    assert run(sample, clock=clock, random=draws) == Ok(2.0)
    assert run(varied >> take(1) ^ collect(), clock=clock, random=draws) == Ok(
        FrozenList((1.0,))
    )
    assert draws.samples.empty()
    assert clock.now() == start


def exceeds_one(seconds: float) -> bool:
    return seconds > 1


def test_stream_consumers_inspect_one_fresh_schedule_each() -> None:
    schedule = Linear(seconds=1) >> jitter >> take(3)
    longest = schedule ^ maximum()
    discarded = schedule ^ drain()
    _ = assert_type(longest, Effect[float, Empty, Random])
    _ = assert_type(discarded, Effect[None, Never, Random])
    draws = scripted(0.5, 0.5, 0.5, 0.5, 0.5, 0.5)
    assert run(longest, random=draws) == Ok(3.0)
    assert run(discarded, random=draws) == Ok(None)
    assert draws.samples.empty()
    assert (schedule >> take(0) ^ maximum() > run) == Err(Empty())


def test_the_jitter_requirement_survives_either_operand_order() -> None:
    varied = Spaced(seconds=10) >> jitter >> take(1)
    fixed = Spaced(seconds=12) >> take(1)
    first_pause = fixed >> then(varied)
    last_pause = varied >> then(fixed)
    either = first_pause | Times(count=1)
    both = (fixed & varied) >> cap(seconds=9)
    _ = assert_type(first_pause, Schedule[Random])
    _ = assert_type(last_pause, Schedule[Random])
    _ = assert_type(either, Schedule[Random])
    _ = assert_type(both, Schedule[Random])
    joined = either >> then(both) >> then(last_pause)
    samples = joined ^ collect()
    _ = assert_type(samples, Effect[FrozenList[float], Never, Random])
    assert run(samples, random=FixedRandom(drawn=0.5)) == Ok(
        FrozenList((0.0, 10.0, 9.0, 10.0, 12.0))
    )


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
