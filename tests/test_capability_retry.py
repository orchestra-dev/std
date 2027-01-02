import asyncio
import random
from asyncio import Queue, sleep
from copy import copy
from datetime import timedelta
from typing import assert_type, final
lazy from collections.abc import Iterator

from hypothesis import given, strategies

from std.capabilities import retry
from std.collections import FrozenList
from std.consumers import NoMatch, find_where
from std.effect import (
    Effect,
    Failed,
    Random,
    Succeeded,
    TimedOut,
    effect,
    settled,
)
from std.record import record, stateful
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import Exponential, Linear, Spaced, Times, jitter, take
from std.stream import step
from tests.test_composed_steps import apply_discounts, price_items
from tests.test_effect import Registry, ran, replayed, sized, tools
from tests.test_traced import read, recorded


def test_a_fixed_retry_can_run_without_a_random_provider() -> None:
    outcomes = iter((Err("busy"), Ok(7)))
    work = retry[Spaced(seconds=0)](replayed(outcomes))
    _ = assert_type(work, Effect[int, str])
    assert asyncio.run(ran(work)) == Ok(7)


def test_retry_runs_again_until_it_succeeds() -> None:
    outcomes = iter((Err("first"), Err("second"), Ok(3)))
    assert (retry[Times(count=2)](replayed(outcomes)) > run) == Ok(3)


def test_retry_gives_the_last_failure_when_its_schedule_runs_out() -> None:
    outcomes = iter((Err("first"), Err("second"), Ok(3)))
    assert (
        retry[Times(count=1)](replayed(outcomes)) > run,
        FrozenList.of(outcomes),
    ) == (Err("second"), FrozenList(Ok(3)))


def test_retry_on_an_empty_schedule_runs_once() -> None:
    outcomes = iter((Err("first"), Ok(2)))
    assert (
        retry[Times(count=0)](replayed(outcomes)) > run,
        FrozenList.of(outcomes),
    ) == (Err("first"), FrozenList(Ok(2)))


def test_retry_stops_at_the_first_success() -> None:
    outcomes = iter((Ok(1), Ok(2)))
    assert (
        retry[Times(count=2)](replayed(outcomes)) > run,
        FrozenList.of(outcomes),
    ) == (Ok(1), FrozenList(Ok(2)))


def test_polling_requires_a_match_before_the_next_step() -> None:
    outcomes = iter((Ok(0), Ok(0), Ok(1)))
    ready = replayed(outcomes) ^ find_where(bool)
    poll = retry(on=NoMatch)[Spaced(seconds=1) >> take(1)](ready)
    work = poll >> str
    _ = assert_type(work, Effect[str, str | NoMatch])
    clock = TestClock()
    start = clock.now()
    assert (work > run(clock=clock)) == Err(NoMatch())
    assert (work > run(clock=clock)) == Ok("1")
    assert clock.now() - start == timedelta(seconds=1)


def test_cancelling_the_wait_prevents_the_next_observation() -> None:
    outcomes = iter((Ok(0), Ok(1)))
    ready = replayed(outcomes) ^ find_where(bool)
    poll = retry(on=NoMatch)[Spaced(seconds=10)](ready)
    clock = TestClock()
    start = clock.now()
    assert (poll.limited(seconds=1) > run(clock=clock)) == Err(
        TimedOut(seconds=1)
    )
    assert clock.now() - start == timedelta(seconds=1)
    assert next(outcomes) == Ok(1)


@final
@record
class NotReady: ...


@final
@record
class Broken: ...


type Polled = Result[int, NotReady | Broken]


@effect
async def polled(outcomes: Iterator[Polled]) -> Polled:
    return await sleep(0, next(outcomes))


def test_retry_on_a_kind_retries_that_failure() -> None:
    clock = TestClock()
    start = clock.now()
    outcomes = iter((Err(NotReady()), Err(NotReady()), Ok(3)))
    retried = retry(on=NotReady)[Spaced(seconds=1)](polled(outcomes))
    assert (retried > run(clock=clock), clock.now() - start) == (
        Ok(3),
        timedelta(seconds=2),
    )


def test_retry_on_a_kind_ends_at_another_failure() -> None:
    clock = TestClock()
    start = clock.now()
    outcomes = iter((Err(Broken()), Ok(2)))
    retried = retry(on=NotReady)[Spaced(seconds=1)](polled(outcomes))
    assert (
        retried > run(clock=clock),
        clock.now() - start,
        FrozenList.of(outcomes),
    ) == (Err(Broken()), timedelta(0), FrozenList(Ok(2)))


def test_one_schedule_can_serve_different_failure_selections() -> None:
    clock = TestClock()
    start = clock.now()
    backoff = Linear(seconds=1) >> take(2)
    polling = retry(on=NotReady)[backoff](polled)
    once = retry(on=())[backoff](polled)
    pending = Err(NotReady())
    outcomes = (pending, pending, Ok(3))

    assert (Ok(iter(outcomes)) >> once > run(clock=clock)) == pending
    assert clock.now() == start
    assert (Ok(iter(outcomes)) >> polling > run(clock=clock)) == Ok(3)
    assert clock.now() - start == timedelta(seconds=3)


def test_one_failure_selection_can_use_different_schedules() -> None:
    clock = TestClock()
    start = clock.now()
    pending = Err(NotReady())
    outcomes = (pending, pending, Ok(3))
    polling = retry(on=NotReady)
    quick = polling[Times(count=1)](polled)
    patient = polling[Linear(seconds=1) >> take(2)](polled)

    assert (Ok(iter(outcomes)) >> quick > run(clock=clock)) == pending
    assert clock.now() == start
    assert (Ok(iter(outcomes)) >> patient > run(clock=clock)) == Ok(3)
    assert clock.now() - start == timedelta(seconds=3)


@effect
async def refused() -> Result[int, str]:
    return await sleep(0, Err("refused"))


def test_retry_backs_off_on_virtual_time() -> None:
    clock = TestClock()
    start = clock.now()
    backoff = Exponential(seconds=1) >> take(3)
    assert (retry[backoff](refused()) > run(clock=clock)) == Err("refused")
    assert clock.now() - start == timedelta(seconds=7)


@given(strategies.randoms())
def test_jitter_is_reproducible_with_a_seeded_random(
    seeded: random.Random,
) -> None:
    clock = TestClock()
    start = clock.now()
    jittered = Spaced(seconds=10) >> jitter >> take(3)
    control = copy(seeded)
    waited = sum(10 * (0.8 + 0.4 * control.random()) for _ in range(3))
    assert (
        retry[jittered](refused()) > run(clock=clock, random=seeded)
    ) == Err("refused")
    assert clock.now() - start == timedelta(seconds=waited)


@final
@stateful
class Draws:
    seen: Queue[None]

    def random(self) -> float:
        self.seen.put_nowait(None)
        return 0.5


def test_jitter_only_draws_for_a_delay_that_will_be_used() -> None:
    draws = Draws(seen=Queue())
    clock = TestClock()
    policy = retry(on=NotReady)[Spaced(seconds=1) >> jitter >> take(2)]
    done = iter((Ok(1),))
    broken = iter((Err(Broken()),))
    busy = iter((Err(NotReady()), Ok(2)))
    assert (policy(polled(done)) > run(clock=clock, random=draws)) == Ok(1)
    assert (policy(polled(broken)) > run(clock=clock, random=draws)) == Err(
        Broken()
    )
    assert draws.seen.empty()
    assert (policy(polled(busy)) > run(clock=clock, random=draws)) == Ok(2)
    assert draws.seen.qsize() == 1


def test_skipped_delays_do_not_even_look_up_random() -> None:
    async def skipped() -> None:
        varied = Spaced(seconds=1) >> jitter
        policy = retry(on=NotReady)[varied]
        answers = iter((Ok(1),))
        assert await policy(polled(answers)) == Ok(1)
        failures = iter((Err(Broken()),))
        assert await policy(polled(failures)) == Err(Broken())
        assert await retry[varied & Times(count=0)](refused()) == Err("refused")

    asyncio.run(skipped())


def test_intersection_draws_once_per_shared_delay_in_either_order() -> None:
    varied = Linear(seconds=1) >> jitter
    for budget, seconds in ((0, 0), (2, 3)):
        bound = Times(count=budget)
        for schedule in (varied & bound, bound & varied):
            work = retry[schedule](refused())
            _ = assert_type(work, Effect[int, str, Random])
            draws = Draws(seen=Queue())
            clock = TestClock()
            start = clock.now()
            for execution in (1, 2):
                assert (work > run(clock=clock, random=draws)) == Err("refused")
                assert draws.seen.qsize() == execution * budget
                assert clock.now() - start == timedelta(
                    seconds=execution * seconds
                )


def test_retry_exports_one_span_per_attempt() -> None:
    busy = Failed(error_type="str")
    outcomes = iter((Err("busy"), Err("busy"), Ok(1)))
    tried = replayed(outcomes).traced("try")
    result, spans = recorded(retry[Times(count=2)](tried))
    assert (result, FrozenList.of(span.ending for span in read(spans))) == (
        Ok(1),
        FrozenList(busy, busy, Succeeded()),
    )


def test_retry_keeps_the_price_and_starts_a_new_budget_for_each_item() -> None:
    priced = Queue[int]()
    attempts = Queue[int]()
    busy = iter((True, False, True, False))

    @step
    def price(quantity: int) -> Effect[int, ValueError]:
        priced.put_nowait(quantity)
        return quantity >> price_items

    @step
    def discount(cents: int) -> Effect[float, BlockingIOError | OverflowError]:
        attempts.put_nowait(cents)
        if next(busy):
            blocked = Err(BlockingIOError())
            return settled(blocked)
        return cents >> apply_discounts

    work = (1, 2) >> price >> retry(on=BlockingIOError)[Times(count=1)](
        discount
    ) ^ FrozenList
    _ = assert_type(
        work,
        Effect[
            FrozenList[float],
            ValueError | BlockingIOError | OverflowError,
        ],
    )
    assert priced.empty()
    assert attempts.empty()
    assert (work > run) == Ok(FrozenList(9.0, 18.0))
    assert tuple(priced.get_nowait() for _ in range(priced.qsize())) == (1, 2)
    assert tuple(attempts.get_nowait() for _ in range(attempts.qsize())) == (
        10,
        10,
        20,
        20,
    )


def test_retry_inherits_the_body_and_schedule_requirements() -> None:
    work = retry[Times(count=1)](sized("uv"))
    _ = assert_type(work, Effect[int, str, Registry])
    varied = retry[Linear(seconds=1) >> jitter >> take(2)](sized("uv"))
    _ = assert_type(varied, Effect[int, str, Registry | Random])
    program = ran(tools.provide(work))
    assert asyncio.run(program) == Ok(7)
    assert (tools.provide(varied) > run) == Ok(7)


def test_retry_calls_a_result_step_again_for_the_same_input() -> None:
    busy = iter((True, False))

    def checked(quantity: int) -> Result[int, BlockingIOError]:
        return Err(BlockingIOError()) if next(busy) else Ok(quantity)

    work = 3 >> retry(on=BlockingIOError)[Times(count=1)](checked)
    _ = assert_type(work, Effect[int, BlockingIOError])
    assert (work > run(core_limit=1)) == Ok(3)
