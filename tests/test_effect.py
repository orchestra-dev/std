from asyncio import Barrier, BrokenBarrierError, sleep
from functools import partial
from typing import Final, Never, Protocol, assert_type, final
lazy from collections.abc import Iterator

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Effect,
    Provides,
    Service,
    Steps,
    TimedOut,
    attempted,
    awaited,
    do,
    each,
    effect,
    gathered,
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


type HalfOrText = Effect[int | str, str]
type HalfOrSize = Effect[int, int]


def test_catching_recovers_one_failure_and_keeps_the_others() -> None:
    caught_size = (halved(8) >> small).catching(int) | str
    caught_reason = (halved(3) >> small).catching(str) | len
    _ = assert_type(caught_size, HalfOrText)
    _ = assert_type(caught_reason, HalfOrSize)
    assert (
        run(caught_size),
        run((halved(3) >> small).catching(int) | str),
        run(caught_reason),
        run((halved(8) >> small).catching(str) | len),
    ) == (Ok(value="4"), Err(error="3 is odd"), Ok(value=8), Err(error=4))


def test_catching_recovers_with_an_effect_or_a_result() -> None:
    assert (
        run((halved(8) >> small).catching(int) | halved),
        run((halved(8) >> small).catching(int) | halved_now),
        run((halved(8) >> small).catching(int) | halved(2)),
    ) == (Ok(value=2), Ok(value=2), Ok(value=1))


type HalfNeverFailing = Effect[int, Never]


def test_catching_the_only_failure_leaves_none() -> None:
    measured = halved(3).catching(str) | len
    _ = assert_type(measured, HalfNeverFailing)
    assert run(measured) == Ok(value=8)


def test_catching_needs_a_handler_of_the_caught_failure() -> None:
    _ = assert_type(
        (halved(8) >> small).catching(int) | TextLength(), TextLength
    )


def test_catching_joins_the_requirements_of_its_handler() -> None:
    recovered: Effect[int | str, Never, Registry | Clock] = (
        sized("pip").catching(str) | stamped_empty
    )
    assert run(both_services.provide(recovered)) == Ok(value="0 at 1.5")


def test_a_fallback_effect_runs_only_on_a_failure() -> None:
    numbers = iter((7, 9))
    fallback = attempted(partial(next, numbers), catch=StopIteration)
    recovered: Effect[int, StopIteration] = halved(3) | fallback
    assert (run(recovered), run(halved(8) | fallback), FrozenList(numbers)) == (
        Ok(value=7),
        Ok(value=4),
        FrozenList((9,)),
    )


def test_failing_as_converts_the_failure_and_keeps_a_value() -> None:
    sized_reason: Effect[int, int] = halved(3).failing_as(len)
    assert (run(sized_reason), run(halved(8).failing_as(len))) == (
        Err(error=8),
        Ok(value=4),
    )


def test_tapped_runs_a_step_on_a_value_and_keeps_the_value() -> None:
    tapped: Effect[int, str | int] = halved(8).tapped(small)
    assert (
        run(halved(4).tapped(halved)),
        run(tapped),
        run(halved(3).tapped(small)),
        run(halved(4).tapped(str)),
    ) == (Ok(value=2), Err(error=4), Err(error="3 is odd"), Ok(value=2))


def test_tapped_failure_runs_a_step_on_a_failure_and_keeps_it() -> None:
    tapped: Effect[int, int | str] = small(4).tapped_failure(halved)
    assert (
        run(tapped),
        run(small(3).tapped_failure(halved)),
        run(small(2).tapped_failure(halved)),
        run(small(4).tapped_failure(str)),
    ) == (Err(error=4), Err(error="3 is odd"), Ok(value=2), Err(error=4))


class ClockPort(Protocol):
    def now(self) -> float: ...


class RegistryPort(Protocol):
    def size(self, name: str) -> int | None: ...


class LabelPort(Protocol):
    def label(self, text: str) -> str: ...


@final
class Clock(Service[ClockPort]): ...


@final
class Registry(Service[RegistryPort]): ...


@final
class Label(Service[LabelPort]): ...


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


@final
@record
class Brackets:
    opening: str

    def label(self, text: str) -> str:
        return f"{self.opening}{text}]"


@effect
async def size_of(registry: RegistryPort, *, name: str) -> Result[int, str]:
    found = registry.size(name)
    if found is None:
        return await sleep(0, Err(error=f"no {name}"))
    return await sleep(0, Ok(value=found))


def sized(name: str) -> Effect[int, str, Registry]:
    return Registry.need() >> partial(size_of, name=name)


def now(clock: ClockPort) -> float:
    return clock.now()


def stamp(time: float, *, size: int) -> str:
    return f"{size} at {time}"


def stamped(size: int) -> Effect[str, Never, Clock]:
    return Clock.need() >> now >> partial(stamp, size=size)


def stamped_empty(reason: str) -> Effect[str, Never, Clock]:
    return stamped(len(reason) - 6)


def label_of(labels: LabelPort, *, text: str) -> str:
    return labels.label(text)


def labelled(text: str) -> Effect[str, Never, Label]:
    return Label.need() >> partial(label_of, text=text)


def at(time: float) -> Provides[Clock]:
    return Clock.provides(FixedClock(time=time))


tools: Final = Registry.provides(
    ToolRegistry(sizes=FrozenOrderedDict({"ruff": 41, "uv": 7}))
)
both_services: Final = tools & at(1.5)


def test_need_gives_the_provided_service() -> None:
    assert run(at(2.5).provide(Clock.need() >> now)) == Ok(value=2.5)


def test_a_step_joins_the_requirements_of_both_effects() -> None:
    joined: Effect[str, str, Registry | Clock] = sized("ruff") >> stamped
    assert (
        run(both_services.provide(joined)),
        run(both_services.provide(sized("pip") >> stamped)),
    ) == (Ok(value="41 at 1.5"), Err(error="no pip"))


def test_services_that_cover_more_fit_a_requirement_of_less() -> None:
    covered: Provides[Clock] = both_services
    assert run(covered.provide(Clock.need() >> now)) == Ok(value=1.5)


def test_an_effect_that_needs_less_fits_a_requirement_of_more() -> None:
    needing: Effect[ClockPort, Never, Clock | Registry] = Clock.need()
    assert run(both_services.provide(needing >> now)) == Ok(value=1.5)


def test_a_handler_joins_its_requirements() -> None:
    recovered: Effect[int | str, Never, Registry | Clock] = (
        sized("pip") | stamped_empty
    )
    assert run(both_services.provide(recovered)) == Ok(value="0 at 1.5")


def test_both_join_their_requirements_and_see_the_services() -> None:
    joined: Effect[tuple[int, float], str, Registry | Clock] = sized("uv") & (
        Clock.need() >> now
    )
    assert run(both_services.provide(joined)) == Ok(value=(7, 1.5))


def test_each_and_gathered_see_the_services_in_their_tasks() -> None:
    each_sized: Effect[FrozenList[int], str, Registry] = each(sized)((
        "ruff",
        "uv",
    ))
    gathered_times: Effect[FrozenList[float], Never, Clock] = gathered((
        Clock.need() >> now,
        Clock.need() >> now,
    ))
    assert (
        run(tools.provide(each_sized)),
        run(at(3).provide(gathered_times)),
    ) == (Ok(value=FrozenList((41, 7))), Ok(value=FrozenList((3, 3))))


def test_retried_and_limited_keep_the_requirements() -> None:
    retried: Effect[int, str, Registry] = sized("uv").retried(attempts=2)
    limited: Effect[int, str | TimedOut, Registry] = sized("uv").limited(
        seconds=60
    )
    assert (run(tools.provide(retried)), run(tools.provide(limited))) == (
        Ok(value=7),
        Ok(value=7),
    )


@do
def stamped_size(name: str) -> Steps[str, str, Registry | Clock]:
    size = yield from sized(name)
    clock = yield from Clock.need()
    return f"{size} at {clock.now()}"


def test_do_joins_the_requirements_of_its_steps() -> None:
    made: Effect[str, str, Registry | Clock] = stamped_size("ruff")
    assert run(both_services.provide(made)) == Ok(value="41 at 1.5")


type NeedingAll = Effect[str, str, Registry | Clock | Label]
type NeedingRegistryAndLabel = Effect[str, str, Registry | Label]
type NeedingRegistry = Effect[str, str, Registry]
type NeedingLabel = Effect[str, str, Label]
type NeedingNothing = Effect[str, str, Never]
type SizeNeedingRegistry = Effect[int, str, Registry]


def test_providing_takes_one_requirement_at_a_time() -> None:
    needing = sized("uv") >> stamped >> labelled
    without_clock = at(2).provide(needing)
    without_label = Label.provides(Brackets(opening="[")).provide(without_clock)
    ready = tools.provide(without_label)
    _ = assert_type(needing, NeedingAll)
    _ = assert_type(without_clock, NeedingRegistryAndLabel)
    _ = assert_type(without_label, NeedingRegistry)
    _ = assert_type(ready, NeedingNothing)
    assert run(ready) == Ok(value="[7 at 2]")


def test_combined_services_take_both_requirements() -> None:
    needing = sized("uv") >> stamped >> labelled
    _ = assert_type(both_services.provide(needing), NeedingLabel)


def test_providing_an_unneeded_service_keeps_the_requirements() -> None:
    unneeded = at(1).provide(sized("uv"))
    _ = assert_type(unneeded, SizeNeedingRegistry)
    assert run(tools.provide(unneeded)) == Ok(value=7)


@do
def inner_clock_then_outer() -> Steps[FrozenList[float], Never, Clock]:
    before = yield from Clock.need() >> now
    within = yield from at(9).provide(Clock.need() >> now)
    after = yield from Clock.need() >> now
    return FrozenList((before, within, after))


def test_an_inner_service_holds_only_until_its_effect_ends() -> None:
    assert run(at(1).provide(inner_clock_then_outer())) == Ok(
        value=FrozenList((1, 9, 1))
    )


def test_services_hold_the_tags_they_provide() -> None:
    unprovided: Provides[Clock] = Provides(FrozenOrderedDict())
    assert (
        Clock in both_services,
        Registry in both_services,
        Clock in unprovided,
    ) == (True, True, False)


def test_a_missing_service_fails_with_a_lookup_error() -> None:
    unprovided: Provides[Clock] = Provides(FrozenOrderedDict())
    with pytest.raises(LookupError):
        _ = run(unprovided.provide(Clock.need()))
