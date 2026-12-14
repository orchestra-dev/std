from asyncio import get_running_loop, sleep
from functools import partial
from itertools import accumulate
from queue import Queue
from typing import Final, Never, Protocol, final, override
lazy from collections.abc import Callable, Iterator, Sequence

import pytest

import std.effect
import std.result
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, each, effect, settled
from std.record import record
from std.result import Err, Ok, Result, Steps
from std.runtime import TestClock, run
from std.stream import Stream, streamed

type Carried[T, E] = Result[T, E] | Effect[T, E] | Stream[T, E]
type Observed = Result[object, object]


class Carrier(Protocol):
    def lifted[T, E](self, found: Result[T, E], /) -> Carried[T, E]: ...


@final
class OnResults(Carrier):
    @override
    def lifted[T, E](self, found: Result[T, E], /) -> Result[T, E]:
        return found


@final
class OnEffects(Carrier):
    @override
    def lifted[T, E](self, found: Result[T, E], /) -> Effect[T, E]:
        return settled(found)


@final
class OnStreams(Carrier):
    @override
    def lifted[T, E](self, found: Result[T, E], /) -> Stream[T, E]:
        return streamed(found)


type Case = Callable[[Carrier], Carried[object, object]]

on_results: Final = OnResults()
on_effects: Final = OnEffects()


def single(values: Sequence[object]) -> object:
    match values:
        case [value]:
            return value
        case _:
            return pytest.fail(f"expected one value, got {values!r}")


def observed(found: Carried[object, object]) -> Observed:
    match found:
        case Effect():
            return run(found)
        case Stream():
            return run(found ^ collect()) >> single
        case _:
            return found


@final
@record
class Missing:
    name: str


def doubled(number: int) -> int:
    return number * 2


def halved(number: int) -> Result[int, str]:
    if number % 2:
        return Err(f"{number} is odd")
    return Ok(number // 2)


def measured(text: str) -> int:
    return len(text)


def recovered(text: str) -> Result[int, str]:
    return Ok(len(text))


def refused(text: str) -> Result[int, str]:
    return Err(f"refused {text}")


def ok_then_plain(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(2)) >> doubled


def ok_then_result(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(4)) >> halved


def ok_then_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(3)) >> halved


def ok_then_operand(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(3)) >> Err("operand")


def err_then_plain(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err(2)) >> doubled


def err_then_result(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err(4)) >> halved


def err_then_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err(3)) >> halved


def err_then_operand(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err(3)) >> Ok("operand")


def ok_or_plain(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) | measured


def ok_or_result(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) | recovered


def ok_or_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) | refused


def ok_or_operand(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) | Err("operand")


def err_or_plain(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")) | measured


def err_or_result(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")) | recovered


def err_or_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")) | refused


def err_or_operand(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")) | Ok("operand")


def ok_and_ok(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) & Ok(2)


def ok_and_err(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)) & Err("right")


def err_and_err(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("left")) & Err("right")


missing: Final[Result[int, Missing | str]] = Err(Missing(name="uv"))
unreadable: Final[Result[int, Missing | str]] = Err("unreadable")


def on_kind_hit(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(missing).on(Missing) | Ok(0)


def on_kind_miss(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(unreadable).on(Missing) | Ok(0)


def ok_merged(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)).merged()


def err_merged(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")).merged()


def ok_failing_as(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(1)).failing_as(measured)


def err_failing_as(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")).failing_as(measured)


def on_success_passing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(4)).on_success(halved)


def on_success_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Ok(3)).on_success(halved)


def on_failure_passing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")).on_failure(recovered)


def on_failure_failing(carrier: Carrier) -> Carried[object, object]:
    return carrier.lifted(Err("no")).on_failure(refused)


cases: Final[Sequence[Case]] = (
    ok_then_plain,
    ok_then_result,
    ok_then_failing,
    ok_then_operand,
    err_then_plain,
    err_then_result,
    err_then_failing,
    err_then_operand,
    ok_or_plain,
    ok_or_result,
    ok_or_failing,
    ok_or_operand,
    err_or_plain,
    err_or_result,
    err_or_failing,
    err_or_operand,
    ok_and_ok,
    ok_and_err,
    err_and_err,
    on_kind_hit,
    on_kind_miss,
    ok_merged,
    err_merged,
    ok_failing_as,
    err_failing_as,
    on_success_passing,
    on_success_failing,
    on_failure_passing,
    on_failure_failing,
)


carriers: Final[Sequence[Carrier]] = (on_effects, OnStreams())


@pytest.mark.parametrize("carrier", carriers, ids=["effect", "stream"])
@pytest.mark.parametrize("case", cases)
def test_every_carrier_observes_what_a_result_gives(
    case: Case, carrier: Carrier
) -> None:
    assert observed(case(carrier)) == observed(case(on_results))


def ok_raced_ok(carrier: OnResults | OnEffects) -> Carried[object, object]:
    return carrier.lifted(Ok(1)).race_with(Ok(2))


def ok_raced_err(carrier: OnResults | OnEffects) -> Carried[object, object]:
    return carrier.lifted(Ok(1)).race_with(Err("right"))


def err_raced_ok(carrier: OnResults | OnEffects) -> Carried[object, object]:
    return carrier.lifted(Err("left")).race_with(Ok(2))


def err_raced_err(carrier: OnResults | OnEffects) -> Carried[object, object]:
    return carrier.lifted(Err("left")).race_with(Err("right"))


races: Final[
    Sequence[Callable[[OnResults | OnEffects], Carried[object, object]]]
] = (ok_raced_ok, ok_raced_err, err_raced_ok, err_raced_err)


@pytest.mark.parametrize("case", races)
def test_an_effect_races_as_a_result_does(
    case: Callable[[OnResults | OnEffects], Carried[object, object]],
) -> None:
    assert observed(case(on_effects)) == observed(case(on_results))


def test_a_race_of_failures_gives_the_left_failure() -> None:
    assert (
        observed(err_raced_err(on_results)),
        observed(err_raced_err(on_effects)),
    ) == (Err("left"), Err("left"))


def test_a_stream_race_merges_both_sides() -> None:
    merged = streamed(Ok(1)) + Ok(2)
    assert run((merged ^ collect()) >> frozenset) == Ok(frozenset((1, 2)))


type Event = tuple[float, int]


@effect
async def waited(seconds: int, *, log: Queue[Event]) -> Result[int, Never]:
    log.put_nowait((get_running_loop().time(), 1))
    await sleep(seconds)
    log.put_nowait((get_running_loop().time(), -1))
    return Ok(seconds)


def events(log: Queue[Event]) -> FrozenList[Event]:
    return FrozenList(log.get_nowait() for _ in range(log.qsize()))


@final
@record
class Ran:
    values: Result[FrozenList[int], Never]
    most_at_once: int
    starts: FrozenList[float]


def ran(found: Effect[FrozenList[int]], *, log: Queue[Event]) -> Ran:
    values = run(found, clock=TestClock())
    seen = events(log)
    return Ran(
        values=values,
        most_at_once=max(accumulate(change for _, change in seen)),
        starts=FrozenList(time for time, change in seen if change > 0),
    )


inputs: Final[FrozenList[int]] = FrozenList((3, 1, 2, 1, 1))


@pytest.mark.parametrize(
    ("at_once", "spaced", "most_at_once"),
    [(1, 0, 1), (2, 0, 2), (5, 0, 5), (1, 2, 1), (2, 2, 2), (5, 2, 2)],
)
def test_each_on_effects_and_on_a_stream_run_alike(
    at_once: int, spaced: float, most_at_once: int
) -> None:
    by_effect = Queue[Event]()
    by_stream = Queue[Event]()
    step = each(partial(waited, log=by_effect), at_once=at_once, spaced=spaced)
    flow = streamed(inputs).each(
        partial(waited, log=by_stream), at_once=at_once, spaced=spaced
    )
    on_effects = ran(step(inputs), log=by_effect)
    assert on_effects == ran((flow ^ collect()), log=by_stream)
    assert (on_effects.values, on_effects.most_at_once) == (
        Ok(inputs),
        most_at_once,
    )


def three_steps(numbers: Iterator[int]) -> Steps[str, str | int]:
    half = yield from halved(next(numbers))
    kept = yield from small(half)
    last = yield from halved(next(numbers))
    return f"{kept} then {last}"


def small(number: int) -> Result[int, int]:
    if number > 2:
        return Err(number)
    return Ok(number)


chained_result: Final = std.result.do(three_steps)
chained_effect: Final = std.effect.do(three_steps)


@pytest.mark.parametrize("numbers", [(4, 6), (3, 6), (8, 6), (4, 5)])
def test_do_on_effects_chains_as_do_on_results(numbers: Sequence[int]) -> None:
    assert run(chained_effect(iter(numbers))) == chained_result(iter(numbers))
