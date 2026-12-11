from asyncio import Barrier, BrokenBarrierError, sleep
from functools import partial
from typing import Final, Never, Protocol, assert_type, final
lazy from collections.abc import Iterator

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Effect,
    Provides,
    Steps,
    TimedOut,
    attempted,
    awaited,
    do,
    each,
    effect,
    gathered,
    need,
    provides,
)
from std.record import error, record
from std.result import Err, Ok, Result
from std.runtime import run


@final
@error
class RefusedError(Exception):
    reason: str


@effect
async def halved(number: int) -> Result[int, str]:
    if number % 2:
        return await sleep(0, Err(error=f"{number} is odd"))
    return await sleep(0, Ok(value=number // 2))


@effect
async def small(number: int) -> Result[int, int]:
    if number > 2:
        return await sleep(0, Err(error=number))
    return await sleep(0, Ok(value=number))


@effect
async def replayed(outcomes: Iterator[Result[int, str]]) -> Result[int, str]:
    return await sleep(0, next(outcomes))


@effect
async def stalled() -> Result[int, str]:
    return await sleep(3600, Ok(value=0))


async def refuse() -> int:
    await sleep(0)
    raise RefusedError(reason="closed")


def reason_of[T, X: Exception](result: Result[T, X]) -> str:
    assert isinstance(result, Err)
    return str(result.error)


def halved_now(number: int) -> Result[int, str]:
    if number % 2:
        return Err(error=f"{number} is odd")
    return Ok(value=number // 2)


def length(reason: str) -> Effect[int, str]:
    return halved(len(reason))


def test_an_effect_succeeds_with_its_value_or_fails_with_its_error() -> None:
    assert (run(halved(2)), run(halved(3))) == (
        Ok(value=1),
        Err(error="3 is odd"),
    )


def test_an_effect_does_nothing_until_it_runs() -> None:
    numbers = iter((1, 2, 3))
    taken = attempted(partial(next, numbers), catch=StopIteration)
    assert (run(taken), run(taken), FrozenList(numbers)) == (
        Ok(value=1),
        Ok(value=2),
        FrozenList((3,)),
    )


def test_attempted_returns_the_exception_it_declares() -> None:
    parsed = attempted(partial(int, "seven"), catch=ValueError)
    assert reason_of(run(parsed)) == (
        "invalid literal for int() with base 10: 'seven'"
    )


def test_attempted_raises_an_exception_it_does_not_declare() -> None:
    parsed = attempted(partial(int, "seven"), catch=KeyError)
    with pytest.raises(ValueError, match="seven"):
        _ = run(parsed)


def test_awaited_returns_what_the_coroutine_gives() -> None:
    slept = awaited(partial(sleep, 0, "rested"), catch=OSError)
    assert run(slept) == Ok(value="rested")


def test_awaited_returns_the_exception_it_declares() -> None:
    assert run(awaited(refuse, catch=RefusedError)) == Err(
        error=RefusedError(reason="closed")
    )


def test_awaited_raises_an_exception_it_does_not_declare() -> None:
    with pytest.raises(RefusedError):
        _ = run(awaited(refuse, catch=OSError))


def test_a_step_runs_the_next_effect_on_a_value() -> None:
    assert (run(halved(8) >> halved), run(halved(6) >> halved)) == (
        Ok(value=2),
        Err(error="3 is odd"),
    )


def test_a_step_takes_a_result_or_a_plain_value() -> None:
    assert (run(halved(8) >> halved_now), run(halved(8) >> str)) == (
        Ok(value=2),
        Ok(value="4"),
    )


def test_a_step_stops_at_the_first_failure() -> None:
    assert run(halved(5) >> halved >> str) == Err(error="5 is odd")


def test_a_step_joins_the_failures_of_both_effects() -> None:
    joined: Effect[int, str | int] = halved(8) >> small
    assert (run(joined), run(halved(3) >> small)) == (
        Err(error=4),
        Err(error="3 is odd"),
    )


def test_a_plain_step_keeps_the_failure_type() -> None:
    named: Effect[str, str] = halved(8) >> str
    kept: Effect[int, str] = halved(8) >> halved_now
    assert (run(named), run(kept)) == (Ok(value="4"), Ok(value=2))


def test_a_handler_recovers_a_failure_and_keeps_a_value() -> None:
    assert (
        run(halved(3) | length),
        run(halved(11) | length),
        run(halved(8) | length),
    ) == (Ok(value=4), Err(error="9 is odd"), Ok(value=4))


def test_a_handled_failure_leaves_the_type() -> None:
    recovered: Effect[int, str] = small(3) | halved
    measured: Effect[int, Never] = halved(3) | len
    assert (run(recovered), run(measured)) == (
        Err(error="3 is odd"),
        Ok(value=8),
    )


def test_a_handler_may_return_a_result() -> None:
    assert run(small(4) | halved_now) == Ok(value=2)


def test_a_trailing_handler_recovers_the_whole_chain() -> None:
    whole: Effect[int, Never] = halved(12) >> halved >> halved | len
    assert run(whole) == Ok(value=8)


def test_both_hold_the_values_of_two_different_effects() -> None:
    both: Effect[tuple[int, str], str] = halved(4) & (halved(8) >> str)
    assert run(both) == Ok(value=(2, "4"))


def test_a_step_binds_tighter_than_both() -> None:
    assert run(halved(4) >> str & halved(8)) == Ok(value=("2", 4))


def test_both_cancel_the_other_effect_at_a_failure() -> None:
    assert (run(stalled() & small(3)), run(small(4) & stalled())) == (
        Err(error=3),
        Err(error=4),
    )


def test_both_join_the_failures_of_their_effects() -> None:
    both: Effect[tuple[int, int], str | int] = halved(2) & small(2)
    assert (run(both), run(halved(2) & small(4))) == (
        Ok(value=(1, 2)),
        Err(error=4),
    )


def test_both_nest_to_hold_more_than_two() -> None:
    assert run(halved(2) & small(2) & halved(8)) == Ok(value=((1, 2), 4))


def test_both_run_their_effects_together() -> None:
    barrier = Barrier(2)
    waited = awaited(barrier.wait, catch=BrokenBarrierError)
    assert run((waited & waited) >> sorted) == Ok(value=[0, 1])


def test_each_runs_a_step_on_every_value_in_order() -> None:
    assert run(each(halved)((2, 8, 4))) == Ok(value=FrozenList((1, 4, 2)))


def test_each_takes_the_values_of_a_step() -> None:
    summed = attempted(partial(range, 2, 9, 2), catch=ValueError)
    assert run(summed >> each(halved) >> sum) == Ok(value=10)


def test_each_cancels_the_rest_at_the_first_failure() -> None:
    assert run(each(small)((1, 3, 2))) == Err(error=3)


def test_gathered_holds_every_value_in_order() -> None:
    assert run(gathered(map(halved, (2, 8, 4)))) == Ok(
        value=FrozenList((1, 4, 2))
    )


def test_gathered_of_nothing_is_empty() -> None:
    nothing: FrozenList[Effect[int, str]] = FrozenList()
    assert run(gathered(nothing)) == Ok(value=FrozenList())


def test_gathered_runs_its_effects_together() -> None:
    barrier = Barrier(2)
    waited = awaited(barrier.wait, catch=BrokenBarrierError)
    assert run(gathered((waited, waited)) >> sorted) == Ok(value=[0, 1])


def test_gathered_cancels_the_rest_at_the_first_failure() -> None:
    assert run(gathered((stalled(), halved(3), stalled()))) == Err(
        error="3 is odd"
    )


def test_gathered_joins_the_failures_of_its_effects() -> None:
    assert run(gathered((halved(4), small(2), small(3)))) == Err(error=3)


def test_retried_runs_again_until_it_succeeds() -> None:
    outcomes = iter((Err(error="first"), Err(error="second"), Ok(value=3)))
    assert run(replayed(outcomes).retried(attempts=3)) == Ok(value=3)


def test_retried_gives_the_last_failure_when_its_attempts_run_out() -> None:
    outcomes = iter((Err(error="first"), Err(error="second"), Ok(value=3)))
    assert (
        run(replayed(outcomes).retried(attempts=2)),
        FrozenList(outcomes),
    ) == (Err(error="second"), FrozenList((Ok(value=3),)))


def test_retried_with_one_attempt_runs_once() -> None:
    outcomes = iter((Err(error="first"), Ok(value=2)))
    assert (
        run(replayed(outcomes).retried(attempts=1)),
        FrozenList(outcomes),
    ) == (Err(error="first"), FrozenList((Ok(value=2),)))


def test_retried_stops_at_the_first_success() -> None:
    outcomes = iter((Ok(value=1), Ok(value=2)))
    assert (
        run(replayed(outcomes).retried(attempts=3)),
        FrozenList(outcomes),
    ) == (Ok(value=1), FrozenList((Ok(value=2),)))


def test_limited_fails_an_effect_that_outlasts_its_seconds() -> None:
    assert run(stalled().limited(seconds=0.01)) == Err(
        error=TimedOut(seconds=0.01)
    )


def test_limited_keeps_the_outcome_of_an_effect_that_finishes() -> None:
    assert (
        run(halved(8).limited(seconds=60)),
        run(halved(3).limited(seconds=60)),
    ) == (Ok(value=4), Err(error="3 is odd"))


@do
def halved_then_small(numbers: Iterator[int]) -> Steps[str, str | int]:
    half = yield from halved(next(numbers))
    kept = yield from small(half)
    last = yield from halved(next(numbers))
    return f"{kept} then {last}"


def test_do_gives_each_step_the_values_before_it() -> None:
    assert run(halved_then_small(iter((4, 6)))) == Ok(value="2 then 3")


def test_do_stops_at_the_first_failure() -> None:
    numbers = iter((8, 6))
    assert (run(halved_then_small(numbers)), FrozenList(numbers)) == (
        Err(error=4),
        FrozenList((6,)),
    )


def test_do_runs_again_from_its_first_step() -> None:
    numbers = iter((4, 6, 3, 8))
    steps = halved_then_small(numbers)
    assert (run(steps), run(steps), FrozenList(numbers)) == (
        Ok(value="2 then 3"),
        Err(error="3 is odd"),
        FrozenList((8,)),
    )


@final
class TextLength:
    def __call__(self, text: str) -> int:
        return len(text)

    def __rrshift__(self, _: object) -> TextLength:
        return self

    def __ror__(self, _: object) -> TextLength:
        return self


def test_a_step_must_take_the_value_before_it() -> None:
    fits: Effect[int, str] = halved(4) >> str >> TextLength()
    _ = assert_type(halved(4) >> TextLength(), TextLength)
    assert run(fits) == Ok(value=1)


def test_a_handler_must_take_the_failure_it_handles() -> None:
    fits: Effect[int, Never] = halved(3) | TextLength()
    _ = assert_type(small(4) | TextLength(), TextLength)
    assert run(fits) == Ok(value=8)


class Clock(Protocol):
    def now(self) -> float: ...


class Registry(Protocol):
    def size(self, name: str) -> int | None: ...


@final
@record
class FixedClock:
    time: float

    def now(self) -> float:
        return self.time


@final
@record
class ToolRegistry:
    sizes: FrozenOrderedDict[str, int]

    def size(self, name: str) -> int | None:
        return self.sizes.get(name)


@effect
async def size_of(registry: Registry, *, name: str) -> Result[int, str]:
    found = registry.size(name)
    if found is None:
        return await sleep(0, Err(error=f"no {name}"))
    return await sleep(0, Ok(value=found))


def sized(name: str) -> Effect[int, str, Registry]:
    return need(Registry) >> partial(size_of, name=name)


def now(clock: Clock) -> float:
    return clock.now()


def stamp(time: float, *, size: int) -> str:
    return f"{size} at {time}"


def stamped(size: int) -> Effect[str, Never, Clock]:
    return need(Clock) >> now >> partial(stamp, size=size)


def stamped_empty(reason: str) -> Effect[str, Never, Clock]:
    return stamped(len(reason) - 6)


def at(time: float) -> Provides[Clock]:
    return provides(Clock)(FixedClock(time=time))


both_services: Final = provides(Registry)(
    ToolRegistry(sizes=FrozenOrderedDict({"ruff": 41, "uv": 7}))
) & at(1.5)


def test_need_gives_the_provided_service() -> None:
    assert run(need(Clock) >> now, services=at(2.5)) == Ok(value=2.5)


def test_a_step_joins_the_requirements_of_both_effects() -> None:
    joined: Effect[str, str, Registry | Clock] = sized("ruff") >> stamped
    assert (
        run(joined, services=both_services),
        run(sized("pip") >> stamped, services=both_services),
    ) == (Ok(value="41 at 1.5"), Err(error="no pip"))


def test_services_that_cover_more_fit_a_requirement_of_less() -> None:
    covered: Provides[Clock] = both_services
    assert run(need(Clock) >> now, services=covered) == Ok(value=1.5)


def test_an_effect_that_needs_less_fits_a_requirement_of_more() -> None:
    needing: Effect[Clock, Never, Clock | Registry] = need(Clock)
    assert run(needing >> now, services=both_services) == Ok(value=1.5)


def test_a_handler_joins_its_requirements() -> None:
    recovered: Effect[int | str, Never, Registry | Clock] = (
        sized("pip") | stamped_empty
    )
    assert run(recovered, services=both_services) == Ok(value="0 at 1.5")


def test_both_join_their_requirements_and_see_the_services() -> None:
    joined: Effect[tuple[int, float], str, Registry | Clock] = sized("uv") & (
        need(Clock) >> now
    )
    assert run(joined, services=both_services) == Ok(value=(7, 1.5))


def test_each_and_gathered_see_the_services_in_their_tasks() -> None:
    each_sized: Effect[FrozenList[int], str, Registry] = each(sized)((
        "ruff",
        "uv",
    ))
    gathered_times: Effect[FrozenList[float], Never, Clock] = gathered((
        need(Clock) >> now,
        need(Clock) >> now,
    ))
    assert (
        run(each_sized, services=both_services),
        run(gathered_times, services=at(3)),
    ) == (Ok(value=FrozenList((41, 7))), Ok(value=FrozenList((3, 3))))


def test_retried_and_limited_keep_the_requirements() -> None:
    retried: Effect[int, str, Registry] = sized("uv").retried(attempts=2)
    limited: Effect[int, str | TimedOut, Registry] = sized("uv").limited(
        seconds=60
    )
    assert (
        run(retried, services=both_services),
        run(limited, services=both_services),
    ) == (Ok(value=7), Ok(value=7))


@do
def stamped_size(name: str) -> Steps[str, str, Registry | Clock]:
    size = yield from sized(name)
    clock = yield from need(Clock)
    return f"{size} at {clock.now()}"


def test_do_joins_the_requirements_of_its_steps() -> None:
    made: Effect[str, str, Registry | Clock] = stamped_size("ruff")
    assert run(made, services=both_services) == Ok(value="41 at 1.5")


def test_provided_leaves_an_effect_that_needs_nothing() -> None:
    bounded: Effect[float, Never] = (need(Clock) >> now).provided(at(4))
    assert run(bounded) == Ok(value=4)


@do
def inner_clock_then_outer() -> Steps[FrozenList[float], Never, Clock]:
    before = yield from need(Clock) >> now
    within = yield from (need(Clock) >> now).provided(at(9))
    after = yield from need(Clock) >> now
    return FrozenList((before, within, after))


def test_provided_layers_over_the_outer_services_until_it_ends() -> None:
    assert run(inner_clock_then_outer(), services=at(1)) == Ok(
        value=FrozenList((1, 9, 1))
    )


def test_services_hold_the_types_they_were_provided_as() -> None:
    provided = provides(FixedClock)(FixedClock(time=1))
    assert (FixedClock in provided, FixedClock in at(1)) == (True, False)


def test_a_service_is_found_by_the_type_it_was_provided_as() -> None:
    with pytest.raises(LookupError):
        _ = run(need(FixedClock), services=at(1))
