from asyncio import Barrier, BrokenBarrierError, sleep
from functools import partial
from typing import final
lazy from collections.abc import Generator, Iterator

import pytest

from std.collections import FrozenList
from std.effect import (
    Effect,
    TimedOut,
    attempted,
    awaited,
    chained,
    failed,
    gathered,
    limited,
    mapped,
    paired,
    recovered,
    retried,
    run,
    sequenced,
    succeeded,
    value_of,
)
from std.record import error
from std.result import Err, Ok, Result


@final
@error
class RefusedError(Exception):
    reason: str


def halved(number: int) -> Effect[int, str]:
    if number % 2:
        return failed(f"{number} is odd")
    return succeeded(number // 2)


async def refuse() -> int:
    await sleep(0)
    raise RefusedError(reason="closed")


async def replay(outcomes: Iterator[Result[int, str]]) -> Result[int, str]:
    return await sleep(0, next(outcomes))


def replayed(outcomes: Iterator[Result[int, str]]) -> Effect[int, str]:
    return partial(replay, outcomes)


def stalled() -> Effect[int, str]:
    return partial(sleep, 3600, Ok(value=0))


def reason_of[T, X: Exception](result: Result[T, X]) -> str:
    assert isinstance(result, Err)
    return str(result.error)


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


def test_mapped_changes_a_value_and_keeps_a_failure() -> None:
    assert (
        run(mapped(halved(8), change=str)),
        run(mapped(halved(3), change=str)),
    ) == (Ok(value="4"), Err(error="3 is odd"))


def test_chained_runs_the_next_effect_on_a_value() -> None:
    assert (
        run(chained(halved(8), step=halved)),
        run(chained(halved(6), step=halved)),
    ) == (Ok(value=2), Err(error="3 is odd"))


def test_chained_stops_at_the_first_failure() -> None:
    assert run(chained(halved(5), step=halved)) == Err(error="5 is odd")


def length(reason: str) -> Effect[int, str]:
    return halved(len(reason))


def test_recovered_handles_a_failure_and_keeps_a_value() -> None:
    assert (
        run(recovered(halved(3), handle=length)),
        run(recovered(halved(11), handle=length)),
        run(recovered(halved(8), handle=length)),
    ) == (Ok(value=4), Err(error="9 is odd"), Ok(value=4))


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
    assert run(mapped(gathered((waited, waited)), change=sorted)) == Ok(
        value=[0, 1]
    )


def test_gathered_cancels_the_rest_at_the_first_failure() -> None:
    assert run(gathered((stalled(), halved(3), stalled()))) == Err(
        error="3 is odd"
    )


def test_retried_runs_again_until_it_succeeds() -> None:
    outcomes = iter((Err(error="first"), Err(error="second"), Ok(value=3)))
    assert run(retried(replayed(outcomes), attempts=3)) == Ok(value=3)


def test_retried_gives_the_last_failure_when_its_attempts_run_out() -> None:
    outcomes = iter((Err(error="first"), Err(error="second"), Ok(value=3)))
    assert (
        run(retried(replayed(outcomes), attempts=2)),
        FrozenList(outcomes),
    ) == (Err(error="second"), FrozenList((Ok(value=3),)))


def test_retried_with_one_attempt_runs_once() -> None:
    outcomes = iter((Err(error="first"), Ok(value=2)))
    assert (
        run(retried(replayed(outcomes), attempts=1)),
        FrozenList(outcomes),
    ) == (Err(error="first"), FrozenList((Ok(value=2),)))


def test_retried_stops_at_the_first_success() -> None:
    outcomes = iter((Ok(value=1), Ok(value=2)))
    assert (
        run(retried(replayed(outcomes), attempts=3)),
        FrozenList(outcomes),
    ) == (Ok(value=1), FrozenList((Ok(value=2),)))


def test_limited_fails_an_effect_that_outlasts_its_seconds() -> None:
    assert run(limited(stalled(), seconds=0.01)) == Err(
        error=TimedOut(seconds=0.01)
    )


def test_limited_keeps_the_outcome_of_an_effect_that_finishes() -> None:
    assert (
        run(limited(halved(8), seconds=60)),
        run(limited(halved(3), seconds=60)),
    ) == (Ok(value=4), Err(error="3 is odd"))


def small(number: int) -> Effect[int, int]:
    if number > 2:
        return failed(number)
    return succeeded(number)


def halved_small(number: int) -> Effect[int, str | int]:
    return chained(halved(number), step=small)


def test_chained_joins_the_failures_of_both_steps() -> None:
    assert run(gathered(map(halved_small, (4, 2)))) == Ok(
        value=FrozenList((2, 1))
    )
    assert (run(halved_small(8)), run(halved_small(3))) == (
        Err(error=4),
        Err(error="3 is odd"),
    )


def test_gathered_joins_the_failures_of_its_effects() -> None:
    assert run(gathered((halved(4), small(2), small(3)))) == Err(error=3)


def test_paired_holds_the_values_of_two_different_effects() -> None:
    assert run(paired((halved(4), mapped(halved(8), change=str)))) == Ok(
        value=(2, "4")
    )


def test_paired_cancels_the_other_effect_at_a_failure() -> None:
    assert (
        run(paired((stalled(), small(3)))),
        run(paired((mapped(small(4), change=str), stalled()))),
    ) == (Err(error=3), Err(error=4))


def halved_and_named(number: int) -> Effect[tuple[int, str], str | int]:
    return paired((halved(number), mapped(small(number), change=str)))


def test_paired_nests_to_hold_more_than_two() -> None:
    assert run(paired((halved_and_named(2), halved(8)))) == Ok(
        value=((1, "2"), 4)
    )


def halved_then_small(
    numbers: Iterator[int],
) -> Generator[Effect[object, str | int], None, str]:
    half = yield from value_of(halved(next(numbers)))
    kept = yield from value_of(small(half))
    last = yield from value_of(halved(next(numbers)))
    return f"{kept} then {last}"


def test_sequenced_gives_each_step_the_values_before_it() -> None:
    steps = sequenced(partial(halved_then_small, iter((4, 6))))
    assert run(steps) == Ok(value="2 then 3")


def test_sequenced_stops_at_the_first_failure() -> None:
    numbers = iter((8, 6))
    assert (
        run(sequenced(partial(halved_then_small, numbers))),
        FrozenList(numbers),
    ) == (Err(error=4), FrozenList((6,)))


def test_sequenced_runs_again_from_its_first_step() -> None:
    numbers = iter((4, 6, 3, 8))
    steps = sequenced(partial(halved_then_small, numbers))
    assert (run(steps), run(steps), FrozenList(numbers)) == (
        Ok(value="2 then 3"),
        Err(error="3 is odd"),
        FrozenList((8,)),
    )
