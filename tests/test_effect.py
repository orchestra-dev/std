import asyncio
import concurrent.futures
from asyncio import (
    Barrier,
    BrokenBarrierError,
    CancelledError,
    Future,
    Queue,
    all_tasks,
    get_running_loop,
    sleep,
)
from contextlib import (
    AbstractContextManager,
    asynccontextmanager,
    contextmanager,
)
from contextvars import ContextVar
from functools import partial, reduce
from itertools import accumulate
from traceback import format_exception
from typing import Final, Literal, Never, Protocol, assert_type, final, override
lazy from asyncio import AbstractEventLoop
lazy from collections.abc import (
    AsyncGenerator,
    Callable,
    Generator,
    Iterator,
    Sequence,
)

import pytest
from anyio import create_task_group

from std import _subscription, blocking
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Cancelled,
    Effect,
    Ending,
    Environment,
    Exit,
    Fork,
    Provides,
    Scope,
    Service,
    Steps,
    TimedOut,
    Unset,
    catching,
    collected,
    do,
    effect,
    entered,
    partitioned,
    settled,
    variable,
)
from std.record import error, record
from std.result import Defect, Err, Ok, Partition, Result, outcome
from std.runtime import TestClock, run
from std.stream import Pipeline, each
lazy from std.collections import OrderedSequence


@final
@error
class RefusedError(Exception):
    reason: str


@effect
async def halved(number: int) -> Result[int, str]:
    if number % 2:
        return await sleep(0, Err(f"{number} is odd"))
    return await sleep(0, Ok(number // 2))


@effect
async def small(number: int) -> Result[int, int]:
    if number > 2:
        return await sleep(0, Err(number))
    return await sleep(0, Ok(number))


@effect
async def replayed(outcomes: Iterator[Result[int, str]]) -> Result[int, str]:
    return await sleep(0, next(outcomes))


@effect
async def stalled() -> Result[int, str]:
    return await sleep(3600, Ok(0))


@record
class Odd:
    number: int


@effect(failing=Odd)
async def halving(number: int) -> int | Odd:
    if number % 2:
        return await sleep(0, Odd(number=number))
    return await sleep(0, number // 2)


async def refuse() -> int:
    await sleep(0)
    raise RefusedError(reason="closed")


def reason_of[T, X: Exception](result: Result[T, X]) -> str:
    assert isinstance(result, Err)
    return str(result.error)


def halved_now(number: int) -> Result[int, str]:
    if number % 2:
        return Err(f"{number} is odd")
    return Ok(number // 2)


def length(reason: str) -> Effect[int, str]:
    return halved(len(reason))


def test_an_effect_succeeds_with_its_value_or_fails_with_its_error() -> None:
    assert (halved(2) > run, halved(3) > run) == (Ok(1), Err("3 is odd"))


@final
class Doubling:
    __slots__: Sequence[str] = ()

    @override
    def __hash__(self) -> int:
        raise TypeError(self)

    def __call__(self, number: int) -> int:
        return number * 2


def test_a_step_that_cannot_be_hashed_runs_as_a_step() -> None:
    assert (settled(Ok(2)) >> Doubling() > run) == Ok(4)


def test_a_partial_of_a_step_that_cannot_be_hashed_runs_as_a_step() -> None:
    assert (settled(Ok(2)) >> partial(Doubling()) > run) == Ok(4)


def test_an_effect_does_nothing_until_it_runs() -> None:
    numbers = iter((1, 2, 3))

    def following() -> int:
        return next(numbers)

    taken = blocking.call(following, catching=StopIteration)
    assert (taken > run, taken > run, FrozenList.of(numbers)) == (
        Ok(1),
        Ok(2),
        FrozenList(3),
    )


def test_a_blocking_call_copies_the_context_of_each_run() -> None:
    label = ContextVar[str]("label")
    work = blocking.call(label.get)
    with label.set("first"):
        assert (work > run(core_limit=1)) == Ok("first")
    with label.set("second"):
        assert (work > run(core_limit=1)) == Ok("second")


def parsed_seven() -> int:
    return int("seven")


def test_blocking_call_returns_the_exception_it_declares() -> None:
    parsed = blocking.call(parsed_seven, catching=ValueError)
    assert reason_of(parsed > run) == (
        "invalid literal for int() with base 10: 'seven'"
    )


def test_blocking_call_raises_an_exception_it_does_not_declare() -> None:
    parsed = blocking.call(parsed_seven, catching=KeyError)
    with pytest.raises(ValueError, match="seven"):
        _ = parsed > run


type ParsedOrMissing = Effect[int, KeyError | ValueError]


def test_blocking_call_with_several_kinds_fails_as_their_union() -> None:
    parsed = blocking.call(parsed_seven, catching=(KeyError, ValueError))
    _ = assert_type(parsed, ParsedOrMissing)
    assert (parsed > run).failing_as(type) == Err(ValueError)


def checked_half(number: int) -> Result[int, str]:
    if number % 2:
        return Err(f"{number} is odd")
    return Ok(number // 2)


def test_only_a_successful_blocking_call_reaches_the_next_step() -> None:
    seen = Queue[int]()

    @Pipeline
    def half(number: int) -> Effect[int, str]:
        return blocking.step(checked_half)(number)

    noted = half >> seen.put_nowait
    assert (3 >> noted > run) == Err("3 is odd")
    assert (8 >> noted > run) == Ok(None)
    assert read(seen) == FrozenList(4)


def half_of_four() -> Result[int, str]:
    return checked_half(4)


def half_of_three() -> Result[int, str]:
    return checked_half(3)


def test_blocking_call_without_a_catch_gives_the_result_the_work_returns() -> (
    None
):
    halved_on_a_thread: Effect[int, str] = blocking.call(half_of_four)
    assert (
        halved_on_a_thread > run,
        blocking.call(half_of_three) > run,
    ) == (Ok(2), Err("3 is odd"))


def letters() -> int:
    return len("seven")


def test_blocking_call_without_a_catch_succeeds_with_a_plain_value() -> None:
    counted: Effect[int, Never] = blocking.call(letters)
    assert (counted > run) == Ok(5)


def test_blocking_call_raises_what_the_work_raises_off_the_event_loop() -> None:
    with pytest.raises(RuntimeError, match="no running event loop"):
        _ = blocking.call(get_running_loop) > run


async def ran[T, E](work: Effect[T, E]) -> Result[T, E]:
    return await work


def blocked_worker(
    loop: AbstractEventLoop,
    *,
    started: asyncio.Event,
    proceed: concurrent.futures.Future[None],
    problem: Exception | None,
) -> None:
    _ = loop.call_soon_threadsafe(started.set)
    proceed.result(timeout=5)
    if problem is not None:
        raise problem


@effect
async def cancelled_thread(
    *,
    problem: Exception | None,
    after: Literal["continue", "end"] = "continue",
) -> Result[None, Never]:
    started = asyncio.Event()
    following, released = Queue[None](), Queue[Ending]()
    proceed = concurrent.futures.Future[None]()

    worker = partial(
        blocked_worker,
        get_running_loop(),
        started=started,
        proceed=proceed,
        problem=problem,
    )
    work = blocking.call(worker).released(by=partial(ending_noted, released))
    plan = work if after == "end" else work >> following.put_nowait
    async with create_task_group() as group:
        task = group.start_soon(ran, _subscription.effect_scope(plan))
        try:
            _ = await started.wait()
            task.cancel()
            await sleep(0)
            await sleep(0)
            assert task.status == task.Status.CANCELLING
            assert released.empty()
        finally:
            proceed.set_result(None)
    assert following.empty()
    assert read(released) == FrozenList(Cancelled())
    return Ok(None)


@pytest.mark.parametrize("after", ["continue", "end"])
def test_interrupted_blocking_calls_release_and_skip_the_next_step(
    *,
    after: Literal["continue", "end"],
) -> None:
    work = cancelled_thread(problem=None, after=after)
    assert (work > run(core_limit=1)) == Ok(None)


def test_blocking_call_observes_an_undeclared_worker_error_during_cancellation() -> (
    None
):
    with pytest.RaisesGroup(RefusedError) as refusal:
        _ = (
            cancelled_thread(problem=RefusedError(reason="worker refused"))
            > run
        )
    [failed] = refusal.value.exceptions
    assert failed == RefusedError(reason="worker refused")


type RestedOrBroken = Effect[str, OSError]


@catching(OSError)
async def rested(text: str) -> str:
    return await sleep(0, text)


def test_effect_catching_succeeds_with_what_the_coroutine_gives() -> None:
    slept = rested("rested")
    _ = assert_type(slept, RestedOrBroken)
    assert (slept > run) == Ok("rested")


@catching(RefusedError)
async def refused_on_call() -> int:
    return await refuse()


def test_effect_catching_returns_the_exception_it_declares() -> None:
    assert (refused_on_call() > run) == Err(RefusedError(reason="closed"))


@catching(LookupError)
async def raised_key_error(key: str) -> int:
    await sleep(0)
    raise KeyError(key)


def test_effect_catching_returns_a_subclass_of_a_declared_exception() -> None:
    assert (raised_key_error("two") > run).failing_as(type) == Err(KeyError)


type RefusedOrBroken = Effect[int, OSError | RefusedError]


@catching(OSError, RefusedError)
async def refused_twice() -> int:
    return await refuse()


def test_effect_catching_several_kinds_fails_as_their_union() -> None:
    _ = assert_type(refused_twice(), RefusedOrBroken)
    assert (refused_twice() > run) == Err(RefusedError(reason="closed"))


@catching(OSError)
async def refused_unlisted() -> int:
    return await refuse()


def test_effect_catching_ends_as_a_defect_on_an_undeclared_exception() -> None:
    with pytest.raises(RefusedError):
        _ = refused_unlisted() > run
    assert (refused_unlisted().exited() > run) == Ok(
        Defect(exception=RefusedError(reason="closed"))
    )


type HalfOrBroken = Effect[int, str | OSError]


@catching(OSError)
async def caught_half(number: int) -> Result[int, str]:
    return await sleep(0, checked_half(number))


def test_effect_catching_keeps_a_failure_the_coroutine_returns() -> None:
    _ = assert_type(caught_half(3), HalfOrBroken)
    assert (caught_half(3) > run, caught_half(8) > run) == (
        Err("3 is odd"),
        Ok(4),
    )


def test_a_step_runs_the_next_effect_on_a_value() -> None:
    assert (halved(8) >> halved > run, halved(6) >> halved > run) == (
        Ok(2),
        Err("3 is odd"),
    )


def test_a_step_takes_a_result_or_a_plain_value() -> None:
    assert (halved(8) >> halved_now > run, halved(8) >> str > run) == (
        Ok(2),
        Ok("4"),
    )


def test_a_step_stops_at_the_first_failure() -> None:
    assert (halved(5) >> halved >> str > run) == Err("5 is odd")


def test_a_step_joins_the_failures_of_both_effects() -> None:
    joined: Effect[int, str | int] = halved(8) >> small
    assert (joined > run, halved(3) >> small > run) == (Err(4), Err("3 is odd"))


def test_a_plain_step_keeps_the_failure_type() -> None:
    named: Effect[str, str] = halved(8) >> str
    kept: Effect[int, str] = halved(8) >> halved_now
    assert (named > run, kept > run) == (Ok("4"), Ok(2))


def test_a_handler_recovers_a_failure_and_keeps_a_value() -> None:
    assert (
        halved(3) | length > run,
        halved(11) | length > run,
        halved(8) | length > run,
    ) == (Ok(4), Err("9 is odd"), Ok(4))


def test_a_handled_failure_leaves_the_type() -> None:
    recovered: Effect[int, str] = small(3) | halved
    measured: Effect[int, Never] = halved(3) | len
    assert (recovered > run, measured > run) == (Err("3 is odd"), Ok(8))


def test_a_handler_may_return_a_result() -> None:
    assert (small(4) | halved_now > run) == Ok(2)


type Fallback = Effect[int, Never]
type Replaced = Effect[str, str]
type PairedWithResult = Effect[tuple[int, str], str]
type CaughtWithResult = Effect[int, int]


def test_step_reads_input_and_fallback_handles_failure() -> None:
    fallback = halved(3) | Ok(0)
    replaced = halved(8) >> str
    caught = (halved(3) >> small).on(str) | Ok(0)
    _ = assert_type(fallback, Fallback)
    _ = assert_type(replaced, Replaced)
    _ = assert_type(caught, CaughtWithResult)
    assert (
        fallback > run,
        replaced > run,
        halved(8) | Ok(0) > run,
        halved(3) >> str > run,
        caught > run,
    ) == (Ok(0), Ok("4"), Ok(4), Err("3 is odd"), Ok(0))


def test_both_takes_a_result() -> None:
    paired = halved(8) & Ok("a")
    _ = assert_type(paired, PairedWithResult)
    assert (paired > run, halved(8) & Err("b") > run) == (
        Ok((4, "a")),
        Err("b"),
    )


def test_a_trailing_handler_recovers_the_whole_chain() -> None:
    whole: Effect[int, Never] = halved(12) >> halved >> halved | len
    assert (whole > run) == Ok(8)


def test_both_hold_the_values_of_two_different_effects() -> None:
    both: Effect[tuple[int, str], str] = halved(4) & (halved(8) >> str)
    assert (both > run) == Ok((2, "4"))


def test_a_step_binds_tighter_than_both() -> None:
    assert (halved(4) >> str & halved(8) > run) == Ok(("2", 4))


def test_both_cancel_the_other_effect_at_a_failure() -> None:
    assert (stalled() & small(3) > run, small(4) & stalled() > run) == (
        Err(3),
        Err(4),
    )


def test_both_join_the_failures_of_their_effects() -> None:
    both: Effect[tuple[int, int], str | int] = halved(2) & small(2)
    assert (both > run, halved(2) & small(4) > run) == (Ok((1, 2)), Err(4))


def test_both_nest_to_hold_more_than_two() -> None:
    assert (halved(2) & small(2) & halved(8) > run) == Ok(((1, 2), 4))


def test_both_run_their_effects_together() -> None:
    barrier = Barrier(2)
    waited = catching(BrokenBarrierError)(barrier.wait)()
    assert ((waited & waited) >> sorted > run) == Ok([0, 1])


def test_each_runs_a_step_on_every_value_in_order() -> None:
    assert (Ok((2, 8, 4)) >> each(halved) > run) == Ok(FrozenList(1, 4, 2))


def test_each_is_a_pipeline_before_it_receives_input() -> None:
    lengths = each(len)
    assert not callable(lengths)
    total = lengths >> sum
    inputs = Ok(("ruff", "uv"))
    plan = inputs >> total
    _ = assert_type(plan, Effect[int])
    assert (plan > run) == (inputs >> lengths >> sum > run) == Ok(6)


def evens() -> range:
    return range(2, 9, 2)


def test_each_takes_the_values_of_a_step() -> None:
    summed = blocking.call(evens, catching=ValueError)
    assert (summed >> each(halved) >> sum > run) == Ok(10)


def test_each_cancels_the_rest_at_the_first_failure() -> None:
    assert (Ok((1, 3, 2)) >> each(small, at_once=3) > run) == Err(3)


type Event = tuple[str, int]


@effect
async def logged(number: int, *, log: Queue[Event]) -> Result[int, int]:
    log.put_nowait(("started", number))
    await sleep(0)
    log.put_nowait(("ended", number))
    return await small(number)


def events(log: Queue[Event]) -> OrderedSequence[Event]:
    return FrozenList.of(log.get_nowait() for _ in range(log.qsize()))


def most_at_once(log: Queue[Event]) -> int:
    return max(
        accumulate(1 if kind == "started" else -1 for kind, _ in events(log))
    )


def test_each_finishes_one_step_before_starting_the_next_by_default() -> None:
    log = Queue[Event]()
    assert (Ok((2, 0)) >> each(partial(logged, log=log)) > run) == Ok(
        FrozenList(2, 0)
    )
    assert events(log) == (
        ("started", 2),
        ("ended", 2),
        ("started", 0),
        ("ended", 0),
    )


def test_each_runs_no_more_steps_at_once_than_its_bound() -> None:
    log = Queue[Event]()
    assert (
        Ok((1, 2, 0, 1, 2)) >> each(partial(logged, log=log), at_once=2) > run
    ) == Ok(FrozenList(1, 2, 0, 1, 2))
    assert most_at_once(log) == 2


def test_bounded_each_pulls_only_when_a_worker_is_available() -> None:
    log = Queue[Event]()
    ready = asyncio.Event()
    advance = asyncio.Event()

    def rows(count: int) -> Iterator[int]:
        for number in range(count):
            log.put_nowait(("pulled", number))
            yield number

    @effect
    async def process(number: int) -> Result[int, Never]:
        if number == 0:
            ready.set()
            _ = await advance.wait()
        elif number == 1:
            _ = await ready.wait()
        else:
            advance.set()
        log.put_nowait(("ended", number))
        return Ok(number)

    work = 3 >> Pipeline(rows) >> each(process, at_once=2)
    assert (work.limited(seconds=2) > run) == Ok(FrozenList(0, 1, 2))
    assert events(log) == (
        ("pulled", 0),
        ("pulled", 1),
        ("ended", 1),
        ("pulled", 2),
        ("ended", 2),
        ("ended", 0),
    )


def two_then_broken(_: int) -> Iterator[int]:
    yield 0
    yield 1
    raise RefusedError(reason="third row")


def test_bounded_each_stops_pulling_on_failure_and_joins_workers() -> None:
    journal = Queue[str]()

    @effect
    async def process(number: int) -> Result[int, str]:
        try:
            if number == 0:
                return await stalled()
            return Err("stop")
        finally:
            journal.put_nowait(str(number))

    work = 0 >> Pipeline(two_then_broken) >> each(process, at_once=2)
    assert (work > run) == Err("stop")
    assert read(journal) == ("1", "0")


def test_bounded_each_reports_an_iterator_error_when_the_row_is_due() -> None:
    log = Queue[Event]()
    mapped = each(partial(logged, log=log), at_once=2)
    with pytest.raises(RefusedError) as raised:
        _ = 0 >> Pipeline(two_then_broken) >> mapped > run
    assert raised.value.reason == "third row"
    assert ("ended", 0) in events(log)


def test_cancelling_each_closes_the_iterator_without_pulling_more() -> None:
    journal = Queue[str]()

    def rows(_: int) -> Iterator[int]:
        try:
            yield from two_then_broken(0)
        finally:
            journal.put_nowait("closed")

    def wait(number: int) -> Effect[int, str]:
        note = noted(journal, str(number))
        return stalled().ensuring(note)

    work = 0 >> Pipeline(rows) >> each(wait, at_once=2)
    assert (work.limited(seconds=1) > run(clock=TestClock())) == Err(
        TimedOut(seconds=1)
    )
    assert sorted(read(journal)) == ["0", "1", "closed"]


def test_bounded_each_replays_short_iterators() -> None:
    def rows(count: int) -> Iterator[int]:
        return iter(range(count))

    plan = each(halved, at_once=3)
    singleton = 1 >> Pipeline(rows) >> plan
    assert (0 >> Pipeline(rows) >> plan > run) == Ok(FrozenList())
    assert (singleton > run) == (singleton > run) == Ok(FrozenList(0))


def test_each_starts_no_step_after_the_first_failure() -> None:
    log = Queue[Event]()
    assert (Ok((1, 3, 2)) >> each(partial(logged, log=log)) > run) == Err(3)
    assert tuple(
        number for kind, number in events(log) if kind == "started"
    ) == (1, 3)


@effect
async def started_then_slept(
    seconds: int,
    *,
    starts: Queue[float],
) -> Result[int, Never]:
    starts.put_nowait(get_running_loop().time())
    return await sleep(seconds, Ok(seconds))


def start_times(starts: Queue[float]) -> OrderedSequence[float]:
    return FrozenList.of(starts.get_nowait() for _ in range(starts.qsize()))


def test_each_spaced_starts_its_steps_that_far_apart() -> None:
    starts = Queue[float]()
    spaced = each(
        partial(started_then_slept, starts=starts), at_once=4, spaced=5
    )
    assert (Ok((1, 1, 1, 1)) >> spaced > run(clock=TestClock())) == Ok(
        FrozenList(1, 1, 1, 1)
    )
    assert start_times(starts) == (0, 5, 10, 15)


def called_with(number: int, *, calls: Queue[int]) -> Result[int, Never]:
    calls.put_nowait(number)
    return Ok(number)


def test_each_runs_a_result_step_only_when_the_effect_runs() -> None:
    calls = Queue[int]()
    flow = Ok((1, 2, 3)) >> each(partial(called_with, calls=calls))
    assert calls.empty()
    assert (flow > run, flow > run) == (Ok(FrozenList(1, 2, 3)),) * 2
    assert tuple(calls.get_nowait() for _ in range(calls.qsize())) == (
        (1, 2, 3) * 2
    )


def started_now(number: int, *, starts: Queue[float]) -> Result[int, Never]:
    starts.put_nowait(get_running_loop().time())
    return Ok(number)


def test_each_spaced_starts_its_result_steps_that_far_apart() -> None:
    starts = Queue[float]()
    spaced = each(partial(started_now, starts=starts), spaced=5)
    assert (Ok((1, 2, 3)) >> spaced > run(clock=TestClock())) == Ok(
        FrozenList(1, 2, 3)
    )
    assert start_times(starts) == (0, 5, 10)


def test_each_spaced_waits_for_a_slot_when_the_bound_is_slower() -> None:
    starts = Queue[float]()
    spaced = each(
        partial(started_then_slept, starts=starts), at_once=1, spaced=5
    )
    assert (Ok((10, 10, 10)) >> spaced > run(clock=TestClock())) == Ok(
        FrozenList(10, 10, 10)
    )
    assert start_times(starts) == (0, 10, 20)


def test_each_starts_all_steps_together_with_at_once_none() -> None:
    starts = Queue[float]()
    unbounded = each(partial(started_then_slept, starts=starts), at_once=None)
    assert (Ok((1, 1, 1)) >> unbounded > run(clock=TestClock())) == Ok(
        FrozenList(1, 1, 1)
    )
    assert start_times(starts) == (0, 0, 0)


def test_partitioned_spaced_starts_its_effects_that_far_apart() -> None:
    starts = Queue[float]()
    works = map(partial(started_then_slept, starts=starts), (1, 1))
    found = partitioned(works, spaced=3)
    assert (found > run(clock=TestClock())) == Ok(
        Partition(values=FrozenList(1, 1), errors=FrozenList())
    )
    assert start_times(starts) == (0, 3)


def test_gathered_runs_no_more_effects_at_once_than_its_bound() -> None:
    log = Queue[Event]()
    works = map(partial(logged, log=log), (2, 0, 1))
    assert (collected(works, at_once=1) > run) == Ok(FrozenList(2, 0, 1))
    assert most_at_once(log) == 1


@effect
async def tasks_alive(_: int, *, alive: Queue[int]) -> Result[int, Never]:
    count = len(all_tasks())
    alive.put_nowait(count)
    return await sleep(0, Ok(0))


def most_tasks_alive(inputs: int, *, at_once: int) -> int:
    alive = Queue[int]()
    works = map(partial(tasks_alive, alive=alive), range(inputs))
    _ = (
        collected(
            works,
            at_once=at_once,
        )
        > run
    )
    return max(alive.get_nowait() for _ in range(alive.qsize()))


def test_gathered_starts_no_more_tasks_than_its_bound() -> None:
    assert most_tasks_alive(40, at_once=2) == most_tasks_alive(2, at_once=2)


def test_collected_refuses_a_bound_below_one() -> None:
    with pytest.raises(ValueError, match=r"^0$"):
        _ = collected(FrozenList[Result[int, str]](), at_once=0)


def test_partitioned_refuses_a_bound_below_one() -> None:
    with pytest.raises(ValueError, match=r"^0$"):
        _ = partitioned(FrozenList[Result[int, str]](), at_once=0)


def test_gathered_holds_every_value_in_order() -> None:
    assert (collected(map(halved, (2, 8, 4))) > run) == Ok(FrozenList(1, 4, 2))


def test_gathered_of_nothing_is_empty() -> None:
    nothing = FrozenList[Effect[int, str]]()
    assert (collected(nothing) > run) == Ok(FrozenList())


def test_gathered_runs_its_effects_together() -> None:
    barrier = Barrier(2)
    waited = catching(BrokenBarrierError)(barrier.wait)()
    assert (collected((waited, waited)) >> sorted > run) == Ok([0, 1])


def test_gathered_cancels_the_rest_at_the_first_failure() -> None:
    assert (collected((stalled(), halved(3), stalled())) > run) == Err(
        "3 is odd"
    )


def test_gathered_joins_the_failures_of_its_effects() -> None:
    assert (collected((halved(4), small(2), small(3))) > run) == Err(3)


type Halves = Effect[FrozenList[int], str]


def test_collected_takes_effects_and_results_together() -> None:
    mixed = collected((halved(2), halved_now(8)))
    _ = assert_type(mixed, Halves)
    assert (mixed > run) == Ok(FrozenList(1, 4))


def test_collected_of_results_is_an_effect() -> None:
    finished = collected((halved_now(2), halved_now(3)))
    _ = assert_type(finished, Halves)
    assert (finished > run) == Err("3 is odd")


def test_each_takes_a_step_that_returns_results() -> None:
    assert (Ok((2, 8)) >> each(halved_now) > run) == Ok(FrozenList(1, 4))


type Split = Effect[Partition[int, str | int], Never]


def test_partitioned_keeps_values_and_failures_in_order() -> None:
    split = partitioned((halved(3), small(2), halved_now(8), small(4)))
    _ = assert_type(split, Split)
    assert (split > run) == Ok(
        Partition(values=FrozenList(2, 4), errors=FrozenList("3 is odd", 4))
    )


def test_partitioned_runs_every_effect_past_a_failure() -> None:
    log = Queue[Event]()
    works = map(partial(logged, log=log), (3, 1, 4))
    split = partitioned(works, at_once=1)
    assert (split > run) == Ok(
        Partition(values=FrozenList(1), errors=FrozenList(3, 4))
    )
    assert events(log) == (
        ("started", 3),
        ("ended", 3),
        ("started", 1),
        ("ended", 1),
        ("started", 4),
        ("ended", 4),
    )


def test_partitioned_runs_no_more_effects_at_once_than_its_bound() -> None:
    log = Queue[Event]()
    works = map(partial(logged, log=log), (3, 1, 4, 2))
    split = partitioned(works, at_once=2)
    assert (split > run) == Ok(
        Partition(values=FrozenList(1, 2), errors=FrozenList(3, 4))
    )
    assert most_at_once(log) == 2


async def refuse_with(reason: str) -> int:
    await sleep(0)
    raise RefusedError(reason=reason)


def crashed(reason: str) -> Effect[int, OSError]:
    return catching(OSError)(refuse_with)(reason)


def test_both_raise_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(RefusedError) as raised:
        _ = halved(2) & crashed("closed") > run
    assert raised.value == RefusedError(reason="closed")


def test_each_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(RefusedError) as raised:
        _ = Ok(("closed",)) >> each(crashed) > run
    assert raised.value == RefusedError(reason="closed")


def test_gathered_cancels_the_rest_at_an_undeclared_exception() -> None:
    journal: Journal = Queue()
    cleanup = noted(journal, "cleaned")
    with pytest.raises(RefusedError):
        _ = collected((stalled().ensuring(cleanup), crashed("closed"))) > run
    assert read(journal) == FrozenList("cleaned")


def test_gathered_preserves_each_concurrent_defect() -> None:
    with pytest.RaisesGroup(RefusedError, RefusedError) as grouped:
        _ = collected((crashed("first"), crashed("second"))) > run
    assert sorted(
        error.reason
        for error in grouped.value.exceptions
        if isinstance(error, RefusedError)
    ) == ["first", "second"]


def test_a_limited_collection_cancels_both_children() -> None:
    journal: Journal = Queue()
    cleanup = noted(journal, "cleaned")
    waiting = collected((
        stalled().ensuring(cleanup),
        stalled().ensuring(cleanup),
    ))
    assert (waiting.limited(seconds=0.01) > run, read(journal)) == (
        Err(TimedOut(seconds=0.01)),
        FrozenList("cleaned", "cleaned"),
    )


def test_limited_fails_an_effect_that_outlasts_its_seconds() -> None:
    assert (stalled().limited(seconds=0.01) > run) == Err(
        TimedOut(seconds=0.01)
    )


def test_limited_keeps_the_outcome_of_an_effect_that_finishes() -> None:
    assert (
        halved(8).limited(seconds=60) > run,
        halved(3).limited(seconds=60) > run,
    ) == (Ok(4), Err("3 is odd"))


@effect
async def underlying_timeout(error: TimeoutError) -> Ok[None]:
    await sleep(0)
    raise error


def test_limited_preserves_a_timeout_raised_by_the_work() -> None:
    original = TimeoutError("work refused")
    with pytest.raises(TimeoutError) as caught:
        _ = underlying_timeout(original).limited(seconds=1) > run
    assert caught.value is original


@do
def halved_then_small(numbers: Iterator[int]) -> Steps[str, str | int]:
    half = yield from halved(next(numbers))
    kept = yield from small(half)
    last = yield from halved(next(numbers))
    return f"{kept} then {last}"


def test_do_gives_each_step_the_values_before_it() -> None:
    assert (halved_then_small(iter((4, 6))) > run) == Ok("2 then 3")


def test_do_stops_at_the_first_failure() -> None:
    numbers = iter((8, 6))
    assert (halved_then_small(numbers) > run, FrozenList.of(numbers)) == (
        Err(4),
        FrozenList(6),
    )


def test_do_runs_again_from_its_first_step() -> None:
    numbers = iter((4, 6, 3, 8))
    steps = halved_then_small(numbers)
    assert (steps > run, steps > run, FrozenList.of(numbers)) == (
        Ok("2 then 3"),
        Err("3 is odd"),
        FrozenList(8),
    )


def test_settled_gives_the_result_it_was_made_from() -> None:
    found: Effect[int] = settled(Ok(4))
    missing: Effect[Never, str] = settled(Err("missing"))
    assert (found > run, missing > run) == (Ok(4), Err("missing"))


def test_settled_steps_like_any_effect() -> None:
    assert (settled(Ok(4)) >> halved >> small > run) == Ok(2)


type FinishedOne = Ok[int, Never]
type FinishedHalf = Result[int, str]


@effect
async def awaited_half(number: int) -> Result[int, str]:
    one = await Ok(1)
    half = await halved_now(number)
    _ = assert_type(one, FinishedOne)
    return assert_type(half, FinishedHalf)


def test_awaiting_a_result_gives_it_back() -> None:
    assert (awaited_half(8) > run, awaited_half(3) > run) == (
        Ok(4),
        Err("3 is odd"),
    )


def kept_below_three(number: int) -> Result[int, RefusedError]:
    if number < 3:
        return Ok(number)
    return Err(RefusedError(reason=f"{number} is too big"))


@do
def checked_then_halved(
    numbers: Iterator[int],
) -> Steps[int, str | RefusedError]:
    kept = yield from kept_below_three(next(numbers))
    half = yield from halved(next(numbers))
    return assert_type(kept, int) + half


def test_do_takes_the_value_of_an_ok() -> None:
    assert (checked_then_halved(iter((2, 6))) > run) == Ok(5)


def test_do_stops_at_an_err() -> None:
    numbers = iter((8, 6))
    assert (checked_then_halved(numbers) > run, FrozenList.of(numbers)) == (
        Err(RefusedError(reason="8 is too big")),
        FrozenList(6),
    )


SIZES: Final = {"uv": 3}


@do
def looked_up(name: str) -> Steps[int, RefusedError]:
    size = yield from outcome(
        SIZES.get(name), otherwise=RefusedError(reason=name)
    )
    return size * 2


def test_do_takes_an_optional_value_with_a_failure_for_none() -> None:
    assert (looked_up("uv") > run, looked_up("pip") > run) == (
        Ok(6),
        Err(RefusedError(reason="pip")),
    )


@final
class TextLength:
    def __call__(self, text: str) -> int:
        return len(text)

    def __rrshift__(self, _: object) -> TextLength:
        return self

    def __ror__(self, _: object) -> TextLength:
        return self


def test_an_effect_step_reads_the_preceding_value() -> None:
    joined: Effect[int, str | int] = halved(4) >> small
    assert (
        joined > run,
        halved(3) >> small > run,
        halved(6) >> small > run,
    ) == (Ok(2), Err("3 is odd"), Err(3))


type HalvedTwice = Result[int, str]


def test_run_joins_a_step_that_returns_an_effect() -> None:
    halved_twice = halved(4) >> halved > run
    _ = assert_type(halved_twice, HalvedTwice)
    assert (halved_twice, halved(6) >> halved > run) == (Ok(1), Err("3 is odd"))


def test_run_joins_a_handler_that_returns_an_effect() -> None:
    recovered = halved(3) | length > run
    caught = halved(3).on(str) | length > run
    _ = assert_type(recovered, HalvedTwice)
    _ = assert_type(caught, HalvedTwice)
    assert (recovered, caught) == (Ok(4), Ok(4))


def test_an_effect_step_joins_its_requirements() -> None:
    @do
    def timed(size: int) -> Steps[tuple[int, float], Never, Clock]:
        return size, (yield from (Clock.need() >> now))

    joined = sized("uv") >> timed
    _ = assert_type(joined, Effect[tuple[int, float], str, Registry | Clock])
    assert (both_services.provide(joined) > run) == Ok((7, 1.5))


def test_a_step_must_take_the_value_before_it() -> None:
    fits: Effect[int, str] = halved(4) >> str >> TextLength()
    _ = assert_type(halved(4) >> TextLength(), TextLength)
    assert (fits > run) == Ok(1)


def test_a_handler_must_take_the_failure_it_handles() -> None:
    fits: Effect[int, Never] = halved(3) | TextLength()
    _ = assert_type(small(4) | TextLength(), TextLength)
    assert (fits > run) == Ok(8)


type HalfOrText = Effect[int | str, str]
type HalfOrSize = Effect[int, int]


def test_on_recovers_one_failure_and_keeps_the_others() -> None:
    caught_size = (halved(8) >> small).on(int) | str
    caught_reason = (halved(3) >> small).on(str) | len
    _ = assert_type(caught_size, HalfOrText)
    _ = assert_type(caught_reason, HalfOrSize)
    assert (
        caught_size > run,
        (halved(3) >> small).on(int) | str > run,
        caught_reason > run,
        (halved(8) >> small).on(str) | len > run,
    ) == (Ok("4"), Err("3 is odd"), Ok(8), Err(4))


def test_on_recovers_with_an_effect_or_a_result() -> None:
    assert (
        (halved(8) >> small).on(int) | halved > run,
        (halved(8) >> small).on(int) | halved_now > run,
        (halved(8) >> small).on(int) | halved(2) > run,
    ) == (Ok(2), Ok(2), Ok(1))


type HalfNeverFailing = Effect[int, Never]


def test_on_the_only_failure_leaves_none() -> None:
    measured = halved(3).on(str) | len
    _ = assert_type(measured, HalfNeverFailing)
    assert (measured > run) == Ok(8)


def test_on_needs_a_handler_of_the_caught_failure() -> None:
    _ = assert_type((halved(8) >> small).on(int) | TextLength(), TextLength)


def test_on_joins_the_requirements_of_its_handler() -> None:
    recovered: Effect[int | str, Never, Registry | Clock] = (
        sized("pip").on(str) | stamped_empty
    )
    assert (both_services.provide(recovered) > run) == Ok("0 at 1.5")


def test_a_fallback_effect_runs_only_on_a_failure() -> None:
    numbers = iter((7, 9))

    def following() -> int:
        return next(numbers)

    fallback = blocking.call(following, catching=StopIteration)
    recovered: Effect[int, StopIteration] = halved(3) | fallback
    assert (
        recovered > run,
        halved(8) | fallback > run,
        FrozenList.of(numbers),
    ) == (
        Ok(7),
        Ok(4),
        FrozenList(9),
    )


def test_failing_as_converts_the_failure_and_keeps_a_value() -> None:
    sized_reason: Effect[int, int] = halved(3).failing_as(len)
    assert (sized_reason > run, halved(8).failing_as(len) > run) == (
        Err(8),
        Ok(4),
    )


def test_on_success_runs_a_step_on_a_value_and_keeps_the_value() -> None:
    watched: Effect[int, str | int] = halved(8).on_success(small)
    assert (
        halved(4).on_success(halved) > run,
        watched > run,
        halved(3).on_success(small) > run,
    ) == (Ok(2), Err(4), Err("3 is odd"))


def test_on_failure_runs_a_step_on_a_failure_and_keeps_it() -> None:
    watched: Effect[int, int | str] = small(4).on_failure(halved)
    assert (
        watched > run,
        small(3).on_failure(halved) > run,
        small(2).on_failure(halved) > run,
    ) == (Err(4), Err("3 is odd"), Ok(2))


type HalfOrReason = Effect[int | str, Never]


def test_merged_gives_the_value_or_the_failure_as_the_value() -> None:
    merged = halved(3).merged()
    _ = assert_type(merged, HalfOrReason)
    assert (merged > run, halved(8).merged() > run) == (Ok("3 is odd"), Ok(4))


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


@record
class FixedClock:
    time: float

    def now(self) -> float:
        return self.time


@record
class ToolRegistry:
    sizes: FrozenOrderedDict[str, int]

    def size(self, name: str) -> int | None:
        return self.sizes.get(name)


@record
class Brackets:
    opening: str

    def label(self, text: str) -> str:
        return f"{self.opening}{text}]"


@effect
async def size_of(registry: RegistryPort, *, name: str) -> Result[int, str]:
    found = registry.size(name)
    if found is None:
        return await sleep(0, Err(f"no {name}"))
    return await sleep(0, Ok(found))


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
    ToolRegistry(sizes=FrozenOrderedDict.of({"ruff": 41, "uv": 7}))
)
both_services: Final = tools & at(1.5)


def test_need_gives_the_provided_service() -> None:
    assert (at(2.5).provide(Clock.need() >> now) > run) == Ok(2.5)


def test_a_step_joins_the_requirements_of_both_effects() -> None:
    joined: Effect[str, str, Registry | Clock] = sized("ruff") >> stamped
    assert (
        both_services.provide(joined) > run,
        both_services.provide(sized("pip") >> stamped) > run,
    ) == (Ok("41 at 1.5"), Err("no pip"))


def test_services_that_cover_more_fit_a_requirement_of_less() -> None:
    covered: Provides[Clock] = both_services
    assert (covered.provide(Clock.need() >> now) > run) == Ok(1.5)


def test_an_effect_that_needs_less_fits_a_requirement_of_more() -> None:
    needing: Effect[ClockPort, Never, Clock | Registry] = Clock.need()
    assert (both_services.provide(needing >> now) > run) == Ok(1.5)


def test_a_handler_joins_its_requirements() -> None:
    recovered: Effect[int | str, Never, Registry | Clock] = (
        sized("pip") | stamped_empty
    )
    assert (both_services.provide(recovered) > run) == Ok("0 at 1.5")


def test_both_join_their_requirements_and_see_the_services() -> None:
    joined: Effect[tuple[int, float], str, Registry | Clock] = sized("uv") & (
        Clock.need() >> now
    )
    assert (both_services.provide(joined) > run) == Ok((7, 1.5))


def test_each_and_gathered_see_the_services_in_their_tasks() -> None:
    each_sized: Effect[FrozenList[int], str, Registry] = Ok((
        "ruff",
        "uv",
    )) >> each(sized)
    collected_times: Effect[FrozenList[float], Never, Clock] = collected((
        Clock.need() >> now,
        Clock.need() >> now,
    ))
    assert (
        tools.provide(each_sized) > run,
        at(3).provide(collected_times) > run,
    ) == (Ok(FrozenList(41, 7)), Ok(FrozenList(3, 3)))


def test_limited_keeps_the_requirements() -> None:
    limited: Effect[int, str | TimedOut, Registry] = sized("uv").limited(
        seconds=60
    )
    assert (tools.provide(limited) > run) == Ok(7)


@do
def stamped_size(name: str) -> Steps[str, str, Registry | Clock]:
    size = yield from sized(name)
    clock = yield from Clock.need()
    return f"{size} at {clock.now()}"


def test_do_joins_the_requirements_of_its_steps() -> None:
    made: Effect[str, str, Registry | Clock] = stamped_size("ruff")
    assert (both_services.provide(made) > run) == Ok("41 at 1.5")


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
    assert (ready > run) == Ok("[7 at 2]")


def test_combined_services_take_both_requirements() -> None:
    needing = sized("uv") >> stamped >> labelled
    _ = assert_type(both_services.provide(needing), NeedingLabel)


def test_providing_an_unneeded_service_keeps_the_requirements() -> None:
    unneeded = at(1).provide(sized("uv"))
    _ = assert_type(unneeded, SizeNeedingRegistry)
    assert (tools.provide(unneeded) > run) == Ok(7)


@do
def inner_clock_then_outer() -> Steps[FrozenList[float], Never, Clock]:
    before = yield from Clock.need() >> now
    within = yield from at(9).provide(Clock.need() >> now)
    after = yield from Clock.need() >> now
    return FrozenList(before, within, after)


def test_an_inner_service_holds_only_until_its_effect_ends() -> None:
    assert (at(1).provide(inner_clock_then_outer()) > run) == Ok(
        FrozenList(1, 9, 1)
    )


def test_services_hold_the_tags_they_provide() -> None:
    unprovided = Provides[Clock]()
    assert (
        Clock in both_services,
        Registry in both_services,
        Clock in unprovided,
    ) == (True, True, False)


def test_a_missing_service_fails_with_a_lookup_error() -> None:
    unprovided = Provides[Clock]()
    with pytest.raises(LookupError):
        _ = unprovided.provide(Clock.need()) > run


type Journal = Queue[str]


def read[T](journal: Queue[T]) -> OrderedSequence[T]:
    return FrozenList.of(journal.get_nowait() for _ in range(journal.qsize()))


@effect
async def noted(journal: Journal, entry: str) -> Result[None, Never]:
    written = Ok(journal.put_nowait(entry))
    return await sleep(0, written)


@effect
async def opened(journal: Journal, *, name: str) -> Result[str, str]:
    if name.startswith("broken"):
        return await sleep(0, Err(f"{name} would not open"))
    journal.put_nowait(f"open {name}")
    return await sleep(0, Ok(name))


def closing(journal: Journal) -> Callable[[str, Ending], Effect[None, Never]]:
    return partial(closed, journal)


def closed(journal: Journal, name: str, _: Ending) -> Effect[None, Never]:
    return noted(journal, f"close {name}")


def resource(journal: Journal, name: str) -> Effect[str, str, Scope]:
    return opened(journal, name=name).released(by=closing(journal))


@effect
async def used(journal: Journal, name: str) -> Result[str, Never]:
    journal.put_nowait(f"use {name}")
    return await sleep(0, Ok(name))


def broken(journal: Journal, _: str) -> Effect[str, str, Scope]:
    return resource(journal, "broken")


def test_ensuring_runs_the_cleanup_after_a_success_or_a_failure() -> None:
    journal: Journal = Queue()
    cleanup = noted(journal, "cleaned")
    assert (
        halved(4).ensuring(cleanup) > run,
        halved(3).ensuring(cleanup) > run,
        read(journal),
    ) == (Ok(2), Err("3 is odd"), FrozenList("cleaned", "cleaned"))


def test_ensuring_runs_the_cleanup_when_a_sibling_cancels_it() -> None:
    journal: Journal = Queue()
    cleanup = noted(journal, "cleaned")
    assert (stalled().ensuring(cleanup) & small(3) > run, read(journal)) == (
        Err(3),
        FrozenList("cleaned"),
    )


def test_ensuring_runs_the_cleanup_when_a_limit_cancels_it() -> None:
    journal: Journal = Queue()
    limited = stalled().ensuring(noted(journal, "cleaned"))
    assert (limited.limited(seconds=0.01) > run, read(journal)) == (
        Err(TimedOut(seconds=0.01)),
        FrozenList("cleaned"),
    )


def test_ensuring_joins_the_requirements_of_the_cleanup() -> None:
    journal: Journal = Queue()
    cleanup = Clock.need() >> now >> str >> partial(noted, journal)
    joined: Effect[int, str, Registry | Clock] = sized("uv").ensuring(cleanup)
    assert (both_services.provide(joined) > run, read(journal)) == (
        Ok(7),
        FrozenList("1.5"),
    )


def stalling(_: str) -> Effect[int, str]:
    return stalled()


def timed_release(
    journal: Journal,
    _value: int,
    _ending: Ending,
) -> Effect[None, Never, Clock]:
    return Clock.need() >> now >> str >> partial(noted, journal)


@do
def two_resources(journal: Journal) -> Steps[str, str, Scope]:
    first = yield from resource(journal, "first")
    second = yield from resource(journal, "second")
    used_both = yield from used(journal, f"{first} and {second}")
    return used_both


def test_scoped_releases_in_reverse_order_once_the_work_succeeds() -> None:
    journal: Journal = Queue()
    assert (two_resources(journal) > run, read(journal)) == (
        Ok("first and second"),
        FrozenList(
            "open first",
            "open second",
            "use first and second",
            "close second",
            "close first",
        ),
    )


def test_scoped_releases_what_it_acquired_when_a_step_fails() -> None:
    journal: Journal = Queue()
    failing = resource(journal, "first") >> partial(broken, journal)
    assert (failing > run, read(journal)) == (
        Err("broken would not open"),
        FrozenList("open first", "close first"),
    )


type UsedInScope = Effect[str, str]


def test_scoped_joins_a_step_that_returns_an_effect() -> None:
    journal: Journal = Queue()
    held = _subscription.effect_scope(
        resource(journal, "first") >> partial(used, journal)
    )
    _ = assert_type(held, UsedInScope)
    assert (held > run, read(journal)) == (
        Ok("first"),
        FrozenList("open first", "use first", "close first"),
    )


def test_scoped_releases_when_a_sibling_cancels_the_work() -> None:
    journal: Journal = Queue()
    holding = resource(journal, "first") >> stalling
    assert (holding & (halved(6) >> small) > run, read(journal)) == (
        Err(3),
        FrozenList("open first", "close first"),
    )


def test_scoped_releases_when_a_limit_cancels_the_work() -> None:
    journal: Journal = Queue()
    holding = resource(journal, "first") >> stalling
    assert (
        _subscription.effect_scope(holding).limited(seconds=0.01) > run,
        read(journal),
    ) == (
        Err(TimedOut(seconds=0.01)),
        FrozenList("open first", "close first"),
    )


@do
def inner_then_outer(journal: Journal) -> Steps[str, str, Scope]:
    outer = yield from resource(journal, "outer")
    inner = yield from _subscription.effect_scope(
        resource(journal, "inner") >> partial(used, journal)
    )
    return f"{outer} after {inner}"


def test_a_nested_scope_releases_when_it_ends() -> None:
    journal: Journal = Queue()
    assert (inner_then_outer(journal) > run, read(journal)) == (
        Ok("outer after inner"),
        FrozenList(
            "open outer",
            "open inner",
            "use inner",
            "close inner",
            "close outer",
        ),
    )


def test_scoped_takes_the_scope_out_of_the_requirements() -> None:
    journal: Journal = Queue()
    needing = resource(journal, "first") >> sized
    _ = assert_type(_subscription.effect_scope(needing), SizeNeedingRegistry)
    assert (tools.provide(_subscription.effect_scope(needing)) > run) == Err(
        "no first"
    )


def test_a_release_sees_the_services_of_its_acquire() -> None:
    journal: Journal = Queue()
    work = halved(8).released(by=partial(timed_release, journal))
    acquired = at(4).provide(work)
    assert (acquired > run, read(journal)) == (Ok(4), FrozenList("4"))


@asynccontextmanager
async def connection(journal: Journal, name: str) -> AsyncGenerator[str]:
    journal.put_nowait(f"connect {name}")
    try:
        yield name
    finally:
        journal.put_nowait(f"disconnect {name}")


@contextmanager
def lock(journal: Journal, name: str) -> Generator[str]:
    journal.put_nowait(f"lock {name}")
    try:
        yield name
    finally:
        journal.put_nowait(f"unlock {name}")


def refused(name: str) -> AbstractContextManager[str]:
    raise RefusedError(reason=name)


@do
def connected(journal: Journal) -> Steps[str, OSError, Scope]:
    held = yield from entered(partial(lock, journal, "table"), catching=OSError)
    talking = yield from entered(
        partial(connection, journal, "db"), catching=OSError
    )
    return f"{talking} with {held}"


def test_entered_exits_context_managers_in_reverse_order() -> None:
    journal: Journal = Queue()
    assert (connected(journal) > run, read(journal)) == (
        Ok("db with table"),
        FrozenList("lock table", "connect db", "disconnect db", "unlock table"),
    )


def test_entered_returns_the_exception_it_declares() -> None:
    assert (
        entered(partial(refused, "busy"), catching=RefusedError) > run
    ) == Err(RefusedError(reason="busy"))


type HeldOrRefused = Effect[str, OSError | RefusedError, Scope]


def test_entered_with_several_kinds_fails_as_their_union() -> None:
    held = entered(partial(refused, "busy"), catching=(OSError, RefusedError))
    _ = assert_type(held, HeldOrRefused)
    assert (held > run) == Err(RefusedError(reason="busy"))


def test_entered_exits_when_a_sibling_cancels_the_work() -> None:
    journal: Journal = Queue()
    holding = (
        entered(partial(connection, journal, "db"), catching=OSError)
        >> stalling
    )
    assert (holding & small(3) > run, read(journal)) == (
        Err(3),
        FrozenList("connect db", "disconnect db"),
    )


type Endings = Queue[Ending]


@effect
async def ending_noted(
    endings: Endings,
    _: object,
    ending: Ending,
) -> Result[None, Never]:
    written = Ok(endings.put_nowait(ending))
    return await sleep(0, written)


def watched(endings: Endings) -> Effect[int, str, Scope]:
    return halved(8).released(by=partial(ending_noted, endings))


def test_a_release_sees_how_the_work_ended() -> None:
    endings: Endings = Queue()
    results = (
        watched(endings) > run,
        watched(endings) >> small > run,
        (
            _subscription.effect_scope(watched(endings) >> stalling_number)
            & (halved(6) >> small)
            > run
        ),
    )
    assert (results, read(endings)) == (
        (Ok(4), Err(4), Err(3)),
        FrozenList(Ok(None), Err(4), Cancelled()),
    )


def stalling_number(_: int) -> Effect[int, str]:
    return stalled()


def crashing_number(_: int) -> Effect[int, OSError]:
    return crashed("closed")


def test_a_release_sees_a_defect_when_the_scope_crashes() -> None:
    endings: Endings = Queue()
    ended = (
        _subscription.effect_scope(watched(endings) >> crashing_number).exited()
        > run
    ).value
    assert (ended, read(endings)) == (
        Defect(exception=RefusedError(reason="closed")),
        FrozenList(Defect(exception=RefusedError(reason="closed"))),
    )


type HalfExit = Effect[Exit[int, str], Never]


def test_exited_gives_a_value_or_a_declared_failure() -> None:
    succeeded = halved(8).exited()
    _ = assert_type(succeeded, HalfExit)
    assert (succeeded > run, halved(3).exited() > run) == (
        Ok(Ok(4)),
        Ok(Err("3 is odd")),
    )


def test_exited_keeps_a_defect_with_its_traceback() -> None:
    match (crashed("closed").exited() > run).value:
        case Defect(exception=exception):
            trace = "".join(format_exception(exception))
            assert (exception, "refuse_with" in trace) == (
                RefusedError(reason="closed"),
                True,
            )
        case other:
            pytest.fail(f"expected a defect, got {other!r}")


async def cancelled_elsewhere() -> int:
    waiting: Future[int] = get_running_loop().create_future()
    _ = waiting.cancel()
    return await waiting


def test_exited_gives_cancelled_when_an_awaited_future_is_cancelled() -> None:
    abandoned = catching(OSError)(cancelled_elsewhere)().exited()
    assert (abandoned > run).value == Cancelled()


def test_limited_still_times_out_over_exited() -> None:
    assert (stalled().exited().limited(seconds=0.01) > run) == Err(
        TimedOut(seconds=0.01)
    )


def test_a_failing_sibling_still_cancels_an_exited_side() -> None:
    journal: Journal = Queue()

    @do
    def continued() -> Steps[None, Never]:
        yield from stalled().exited()
        yield from noted(journal, "continued")

    watched_side = continued()
    assert (watched_side & small(3) > run, read(journal)) == (
        Err(3),
        FrozenList(),
    )


@asynccontextmanager
async def transaction(journal: Journal) -> AsyncGenerator[str]:
    journal.put_nowait("begin")
    try:
        yield "transaction"
    except BaseException:
        journal.put_nowait("roll back")
        raise
    journal.put_nowait("commit")


def transacted(journal: Journal) -> Effect[str, OSError, Scope]:
    return entered(partial(transaction, journal), catching=OSError)


def failing_in(_: str) -> Effect[int, int]:
    return small(3)


def stalling_in(_: str) -> Effect[int, str]:
    return stalled()


def test_a_transaction_commits_when_the_work_succeeds() -> None:
    journal: Journal = Queue()
    assert (transacted(journal) > run, read(journal)) == (
        Ok("transaction"),
        FrozenList("begin", "commit"),
    )


def test_a_transaction_rolls_back_when_the_work_fails() -> None:
    journal: Journal = Queue()
    assert (transacted(journal) >> failing_in > run, read(journal)) == (
        Err(3),
        FrozenList("begin", "roll back"),
    )


def test_a_transaction_rolls_back_when_the_work_is_cancelled() -> None:
    journal: Journal = Queue()
    assert (
        (
            _subscription.effect_scope(transacted(journal) >> stalling_in)
            & small(3)
            > run
        ),
        read(journal),
    ) == (Err(3), FrozenList("begin", "roll back"))


def sizes_at(time: float) -> RegistryPort:
    return ToolRegistry(sizes=FrozenOrderedDict.of({"uv": int(time)}))


def tool_registry(_: str) -> RegistryPort:
    return ToolRegistry(sizes=FrozenOrderedDict.of({"ruff": 41, "uv": 7}))


def opened_registry(journal: Journal) -> Effect[RegistryPort, str, Scope]:
    return resource(journal, "registry") >> tool_registry


def bracket_label(_: str) -> LabelPort:
    return Brackets(opening="<")


def opened_label(journal: Journal) -> Effect[LabelPort, str, Scope]:
    return resource(journal, "label") >> bracket_label


def timed_registry(
    journal: Journal,
) -> Effect[RegistryPort, int, Clock | Scope]:
    small_time = Clock.need() >> now >> int >> small
    return small_time.released(by=partial(timed_release, journal)) >> sizes_at


def both_built(journal: Journal) -> Provides[Registry | Label, str]:
    return Registry.built_by(opened_registry(journal)) & Label.built_by(
        opened_label(journal)
    )


def test_a_built_service_is_built_once_however_often_it_is_needed() -> None:
    journal: Journal = Queue()
    needing = (Ok(("ruff", "uv", "ruff")) >> each(sized)) & sized("uv")
    built = Registry.built_by(opened_registry(journal))
    assert (built.provide(needing) > run, read(journal)) == (
        Ok((FrozenList(41, 7, 41), 7)),
        FrozenList("open registry", "close registry"),
    )


def test_built_services_release_in_reverse_order_once_the_work_succeeds() -> (
    None
):
    journal: Journal = Queue()
    needing = sized("uv") >> str >> labelled >> partial(used, journal)
    assert (both_built(journal).provide(needing) > run, read(journal)) == (
        Ok("<7]"),
        FrozenList(
            "open registry",
            "open label",
            "use <7]",
            "close label",
            "close registry",
        ),
    )


def test_built_services_release_in_reverse_order_when_the_work_fails() -> None:
    journal: Journal = Queue()
    needing = labelled("x") >> partial(used, journal) >> sized
    assert (both_built(journal).provide(needing) > run, read(journal)) == (
        Err("no <x]"),
        FrozenList(
            "open registry",
            "open label",
            "use <x]",
            "close label",
            "close registry",
        ),
    )


def test_built_services_release_in_reverse_order_when_cancelled() -> None:
    journal: Journal = Queue()
    stalling_work = both_built(journal).provide(sized("uv") >> stalling_number)
    cancelled = stalling_work.limited(seconds=1)
    assert (cancelled > run(clock=TestClock()), read(journal)) == (
        Err(TimedOut(seconds=1)),
        FrozenList(
            "open registry", "open label", "close label", "close registry"
        ),
    )


def test_a_failed_build_fails_and_releases_what_was_built() -> None:
    journal: Journal = Queue()
    built = Label.built_by(opened_label(journal)) & Registry.built_by(
        resource(journal, "broken") >> tool_registry
    )
    needing = sized("uv") >> str >> partial(used, journal)
    assert (built.provide(needing) > run, read(journal)) == (
        Err("broken would not open"),
        FrozenList("open label", "close label"),
    )


def test_a_build_and_its_release_see_the_services_outside() -> None:
    journal: Journal = Queue()
    built = Registry.built_by(timed_registry(journal))
    work = built.provide(sized("uv"))
    assert (
        at(2).provide(work) > run,
        at(3).provide(work) > run,
        read(journal),
    ) == (Ok(2), Err(3), FrozenList("2"))


def test_the_work_acquires_into_its_own_scope_not_the_builds() -> None:
    journal: Journal = Queue()
    built = Registry.built_by(opened_registry(journal))
    holding = built.provide(resource(journal, "file")) >> partial(used, journal)
    assert (holding > run, read(journal)) == (
        Ok("file"),
        FrozenList(
            "open registry",
            "open file",
            "close registry",
            "use file",
            "close file",
        ),
    )


type BuildingRegistry = Provides[Registry, int, Clock]
type BuildingBoth = Provides[Registry | Label, int | str, Clock]
type FedRegistry = Provides[Registry, int]
type NeedingClockAndLabel = Effect[str, str | int, Clock | Label]
type NeedingClock = Effect[str, str | int, Clock]
type NeedingNothingFailingBoth = Effect[str, str | int, Never]


def test_providing_a_build_trades_its_tag_for_its_needs_and_failures() -> None:
    journal: Journal = Queue()
    building = Registry.built_by(timed_registry(journal))
    both = building & Label.built_by(opened_label(journal))
    needing = sized("uv") >> stamped >> labelled
    without_registry = building.provide(needing)
    without_both = both.provide(needing)
    ready = at(2).provide(without_both)
    _ = assert_type(building, BuildingRegistry)
    _ = assert_type(both, BuildingBoth)
    _ = assert_type(without_registry, NeedingClockAndLabel)
    _ = assert_type(without_both, NeedingClock)
    _ = assert_type(ready, NeedingNothingFailingBoth)
    _ = assert_type((both >> at(1)).provide(needing), NeedingClock)
    _ = assert_type((at(1) >> both).provide(needing), NeedingNothingFailingBoth)
    _ = assert_type((at(1) & both).provide(needing), NeedingClock)
    assert (ready > run, (at(1) >> both).provide(needing) > run) == (
        Ok("<2 at 2]"),
        Ok("<1 at 1]"),
    )


def test_joined_builds_see_only_the_services_outside() -> None:
    journal: Journal = Queue()
    building = Registry.built_by(timed_registry(journal))
    work = sized("uv")
    assert (
        at(2).provide((at(1) & building).provide(work)) > run,
        at(2).provide((building & at(1)).provide(work)) > run,
        at(2).provide((at(1) >> building).provide(work)) > run,
    ) == (Ok(2), Ok(2), Ok(1))


def test_a_build_fed_by_services_needs_nothing() -> None:
    journal: Journal = Queue()
    timed = at(1).provide(timed_registry(journal))
    fed = Registry.built_by(timed)
    _ = assert_type(fed, FedRegistry)
    assert (fed.provide(sized("uv")) > run) == Ok(1)


type ForkedHalf = Effect[Fork[int, str], Never, Scope]
type Ready = Queue[int]


def joined_fork[T, E](fork: Fork[T, E]) -> Effect[T, E | Cancelled]:
    return fork.joined()


@effect
async def signalled(ready: Ready, value: int) -> Result[int, Never]:
    ready.put_nowait(value)
    return await sleep(0, Ok(value))


@effect
async def signal_seen(ready: Ready) -> Result[int, Never]:
    return Ok(await ready.get())


def test_forked_needs_a_scope() -> None:
    _ = assert_type(halved(4).forked(), ForkedHalf)
    assert (halved(4).forked() >> joined_fork > run) == Ok(2)


def test_a_joined_fork_gives_its_failure() -> None:
    assert (halved(3).forked() >> joined_fork > run) == Err("3 is odd")


@do
def left_running(endings: Endings, ready: Ready) -> Steps[str, str, Scope]:
    _ = yield from (
        watched(endings) >> partial(signalled, ready) >> stalling_number
    ).forked()
    seen = yield from signal_seen(ready)
    return f"left at {seen}"


def test_a_fork_left_running_is_interrupted_when_its_scope_ends() -> None:
    endings: Endings = Queue()
    ready: Ready = Queue()
    assert (left_running(endings, ready) > run, read(endings)) == (
        Ok("left at 4"),
        FrozenList(Cancelled()),
    )


def held(ready: Ready, _: str) -> Effect[int, str]:
    return signalled(ready, 1) >> stalling_number


@do
def interrupting(journal: Journal, ready: Ready) -> Steps[None, str, Scope]:
    fork = yield from (
        resource(journal, "held") >> partial(held, ready)
    ).forked()
    _ = yield from signal_seen(ready)
    yield from fork.interrupted()
    written = yield from noted(journal, "next")
    return written


def test_an_interrupted_fork_releases_before_the_next_step() -> None:
    journal: Journal = Queue()
    ready: Ready = Queue()
    assert (interrupting(journal, ready) > run, read(journal)) == (
        Ok(None),
        FrozenList("open held", "close held", "next"),
    )


@do
def joined_twice() -> Steps[int, str | Cancelled, Scope]:
    fork = yield from halved(4).forked()
    first = yield from fork.joined()
    yield from fork.interrupted()
    return first + (yield from fork.joined())


def test_interrupting_a_finished_fork_does_nothing() -> None:
    assert (joined_twice() > run) == Ok(4)


@do
def joined_after_interrupting() -> Steps[int, str | Cancelled, Scope]:
    fork = yield from stalled().forked()
    yield from fork.interrupted()
    joined = yield from fork.joined()
    return joined


def test_joining_an_interrupted_fork_returns_a_typed_failure() -> None:
    interrupted = _subscription.effect_scope(joined_after_interrupting())
    assert (interrupted > run) == Err(Cancelled())
    assert (interrupted | Ok(1) > run) == Ok(1)


def test_collection_propagates_cancellation_during_a_child_call() -> None:
    interrupted = catching(OSError)(cancelled_elsewhere)()
    with pytest.raises(CancelledError):
        _ = collected((interrupted,)) > run


def test_child_cancellation_ends_its_scope_with_cancellation() -> None:
    interrupted = catching(OSError)(cancelled_elsewhere)().forked()

    @do
    def wait_for_child() -> Steps[int, str, Scope]:
        yield from interrupted
        never_reached = yield from stalled()
        return never_reached

    with pytest.raises(CancelledError):
        _ = wait_for_child() > run


def exploding(ready: Ready, _: int) -> Effect[int, Never]:
    ready.put_nowait(0)
    raise RefusedError(reason="forked")


@do
def unjoined(ready: Ready) -> Steps[int, Never, Scope]:
    _ = yield from (settled(Ok(4)) >> partial(exploding, ready)).forked()
    signal = yield from signal_seen(ready)
    return signal


def test_a_fork_that_raised_unjoined_raises_when_its_scope_ends() -> None:
    ready: Ready = Queue()
    with pytest.raises(RefusedError) as raised:
        _ = unjoined(ready) > run
    assert raised.value == RefusedError(reason="forked")


def test_a_fork_sees_the_provided_services() -> None:
    forked = (
        _subscription.effect_scope(Clock.need().forked() >> joined_fork) >> now
    )
    assert (at(2.5).provide(forked) > run) == Ok(2.5)


def test_a_scope_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(RefusedError) as raised:
        _ = crashed("closed") > run
    assert raised.value == RefusedError(reason="closed")


type HalvingOrOdd = Effect[int, Odd]


def test_effect_failing_makes_a_failure_an_err_and_anything_else_ok() -> None:
    halved_even = halving(8)
    _ = assert_type(halved_even, HalvingOrOdd)
    assert (halved_even > run, halving(3) > run) == (Ok(4), Err(Odd(number=3)))


def test_effect_failing_keeps_the_name_of_the_function() -> None:
    assert halving.__name__ == "halving"


type Variable = Effect[str, Unset, Environment]


def test_variable_reads_the_provided_environment() -> None:
    home = variable("HOME")
    _ = assert_type(home, Variable)
    found = Environment.provides({"HOME": "/x"}).provide(home)
    assert (found > run) == Ok("/x")


def test_variable_fails_with_unset_when_the_name_is_missing() -> None:
    found = Environment.provides({}).provide(variable("MISSING"))
    assert (found > run) == Err(Unset(name="MISSING"))


def failed_past(number: int) -> Result[int, int]:
    return Err(number + 1)


def recovered_past(number: int) -> Result[int, int]:
    return Ok(number + 1)


def counted_on(number: int) -> Result[int, Never]:
    return Ok(number + 1)


def failed_then_recovered(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return chain >> failed_past | recovered_past


def stepped(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return chain >> recovered_past


def recovered(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return (chain >> failed_past) | failed_past


def seen(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return chain.on_success(counted_on).on_failure(counted_on)


def converted(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return chain.failing_as(abs).merged() >> failed_past


def caught_each(chain: Effect[int, int], _: int) -> Effect[int, int]:
    return chain.on(int) | failed_past


@pytest.mark.parametrize(
    ("link", "ended"),
    [
        (stepped, Ok(20_000)),
        (recovered, Err(20_001)),
        (failed_then_recovered, Ok(40_000)),
        (seen, Ok(0)),
        (converted, Err(20_000)),
        (caught_each, Ok(0)),
    ],
)
def test_a_chain_of_twenty_thousand_steps_runs(
    link: Callable[[Effect[int, int], int], Effect[int, int]],
    ended: Result[int, int],
) -> None:
    start = settled(Ok(0))
    chain = reduce(link, range(20_000), start)
    assert (chain > run) == ended


@effect
def noted_now(journal: Journal, entry: str) -> Result[str, Never]:
    journal.put_nowait(entry)
    return Ok(entry)


@do
def noted_twice(journal: Journal, name: str) -> Steps[str, Never]:
    yield from noted_now(journal, f"{name} once")
    second_note = yield from noted_now(journal, f"{name} twice")
    return second_note


def test_an_effect_that_never_waits_still_yields_to_the_event_loop() -> None:
    journal: Journal = Queue()
    both = collected((noted_twice(journal, "a"), noted_twice(journal, "b")))
    _ = both > run(core_limit=1)
    assert read(journal) == FrozenList("a once", "b once", "a twice", "b twice")
