from asyncio import Event, Queue, sleep
from collections.abc import AsyncGenerator, Callable, Sequence
from functools import partial, reduce
from operator import add, ne
from pathlib import Path
from typing import Final, Never, assert_type, final

import pytest
from anyio import CancelScope, EndOfStream, move_on_after

from std import _subscription, blocking
from std.collections import FrozenList
from std.consumers import drain, fold, taken, until
from std.effect import (
    Cancelled,
    Clock,
    Effect,
    Failed,
    Fork,
    Scope,
    Span,
    Steps,
    Succeeded,
    TimedOut,
    Tracer,
    annotated,
    collected,
    do,
    effect,
    entered,
    settled,
)
from std.files import file_lines
from std.record import error, record, stateful
from std.result import Defect, Err, Ok, Result
from std.runtime import TestClock, run
from std.schema import Malformed
from std.stream import Stream, each, kept, step, stream, streamed
lazy from std.collections import OrderedSequence


def stream_scope[T, E, Rest = Never](
    source: Stream[T, E, Scope | Rest],
) -> Stream[T, E, Rest]:
    return Stream(_subscription.in_scope(source.subscribed))


type Journal = Queue[str]


def read(journal: Journal) -> OrderedSequence[str]:
    return FrozenList.of(journal.get_nowait() for _ in range(journal.qsize()))


@record
class Unreadable:
    line: int


@final
@error
class BrokenError(Exception):
    reason: str


@stream
async def lines(
    journal: Journal,
    total: int,
) -> AsyncGenerator[Result[str, Unreadable]]:
    try:
        for number in range(total):
            journal.put_nowait(f"read {number}")
            yield await sleep(
                0,
                Err(Unreadable(line=number))
                if number == 7
                else Ok(f"{number}"),
            )
    finally:
        journal.put_nowait("closed")


@stream
async def ticks(
    journal: Journal,
    label: str,
    *,
    every: float,
    total: int,
) -> AsyncGenerator[Result[str, Never]]:
    try:
        for number in range(total):
            yield await sleep(every, Ok(f"{label}{number}"))
    finally:
        journal.put_nowait(f"closed {label}")


@stream
async def endless(
    journal: Journal,
    label: str,
) -> AsyncGenerator[Result[int, Never]]:
    try:
        for number in range(1000):
            journal.put_nowait(f"{label} {number}")
            yield await sleep(0, Ok(number))
    finally:
        journal.put_nowait(f"closed {label}")


@stream
async def crashing() -> AsyncGenerator[Result[int, Never]]:
    yield await sleep(0, Ok(1))
    raise BrokenError(reason="crashed")


def parsed(text: str) -> Result[int, str]:
    return Err("five") if text == "5" else Ok(int(text))


@effect
async def doubled(number: int) -> Result[int, Never]:
    return await sleep(0, Ok(number * 2))


@effect
async def halved(number: int) -> Result[int, str]:
    if number % 2:
        return await sleep(0, Err(f"{number} is odd"))
    return await sleep(0, Ok(number // 2))


def twice(number: int) -> Stream[int]:
    return streamed((number, number))


def none_left(_: object) -> Stream[int]:
    return streamed((-1,))


def refused(_: object) -> Result[None, int]:
    return Err(0)


def zero(_: str) -> int:
    return 0


@do
def clocked(number: int) -> Steps[int, Never, Clock]:
    yield from Clock.need()
    return number


type Numbers = Stream[int, Unreadable | str]
type Recovered = Stream[int, Never]
type UnreadableOnly = Stream[int, Unreadable]
type TextFailing = Stream[int, str]
type Merged = Stream[int | str, Unreadable | str]
type Shown = Stream[int | str, Never]
type Settled = Stream[int | Unreadable | str, Never]
type Refused = Stream[int, Unreadable | str | int]
type Limited = Stream[int, Unreadable | str | TimedOut]
type TracedNumbers = Stream[int, Unreadable | str, Tracer]
type Chunks = Stream[FrozenList[int], Unreadable | str, Clock]
type CollectedNumbers = Effect[FrozenList[int], Unreadable | str, Clock]
type FoldedNumbers = Effect[int, Unreadable | str, Clock]
type DrainedNumbers = Effect[None, Unreadable | str, Clock]
type Values = Stream[int]
type Held = Stream[str, OSError]
type Clocked = Stream[int, Unreadable | str, Clock]


def test_steps_join_the_failures_and_services_of_each_part() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed >> doubled
    _ = assert_type(flow, Numbers)
    _ = assert_type(flow >> clocked, Clocked)
    _ = assert_type(flow >> twice, Numbers)
    _ = assert_type(flow >> halved, Numbers)
    _ = assert_type(flow >> abs, Numbers)
    _ = assert_type(flow | none_left, Recovered)
    _ = assert_type(flow.on(str) | zero, UnreadableOnly)
    _ = assert_type(flow.on(Unreadable) | none_left, TextFailing)
    _ = assert_type((flow + parsed("1")), Numbers)
    _ = assert_type(flow | repr, Shown)
    _ = assert_type(flow + lines(journal, 3), Merged)


def test_shared_methods_join_failures_and_services_as_effects_do() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed >> doubled
    _ = assert_type(flow.failing_as(str), TextFailing)
    _ = assert_type(flow.merged(), Settled)
    _ = assert_type(flow.on_success(clocked), Clocked)
    _ = assert_type(flow.on_failure(refused), Refused)
    _ = assert_type(flow.limited(seconds=1), Limited)
    timed = flow.ensuring(Clock.need())
    _ = assert_type(timed, Clocked)
    _ = assert_type(flow.traced("flow"), TracedNumbers)


def test_shaping_and_endings_keep_failures_and_services() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed >> clocked
    _ = assert_type(flow >> kept(bool), Clocked)
    _ = assert_type(flow.chunked(2), Chunks)
    _ = assert_type((flow ^ FrozenList), CollectedNumbers)
    _ = assert_type((flow ^ fold(int, step=add)), FoldedNumbers)
    _ = assert_type((flow ^ drain()), DrainedNumbers)
    _ = assert_type(flow.chunked(2) >> each(doubled, at_once=2), Chunks)


def test_streamed_takes_values_effects_results_and_streams() -> None:
    numbers = streamed(range(2))
    _ = assert_type(numbers, Values)
    halves = streamed(halved(2))
    _ = assert_type(halves, TextFailing)
    texts = streamed(parsed("1"))
    _ = assert_type(texts, TextFailing)
    single = streamed(range(1))
    again = streamed(single)
    _ = assert_type(again, Values)
    assert (
        streamed((1, 2)) ^ FrozenList > run,
        streamed(halved(4)) ^ FrozenList > run,
        streamed(parsed("5")) ^ FrozenList > run,
        streamed(()) ^ FrozenList > run,
    ) == (
        Ok(FrozenList(1, 2)),
        Ok(FrozenList(2)),
        Err("five"),
        Ok(FrozenList()),
    )


def test_a_stream_ends_at_its_first_failure_and_closes_its_source() -> None:
    journal: Journal = Queue()
    assert ((lines(journal, 10) >> parsed) ^ FrozenList > run) == Err("five")
    assert read(journal) == FrozenList(
        *(f"read {n}" for n in range(6)), "closed"
    )


async def bad_in_the_middle(
    journal: Journal,
) -> AsyncGenerator[Result[int, str]]:
    try:
        yield await sleep(0, Ok(1))
        yield await sleep(0, Err("bad"))
        yield await sleep(0, Ok(3))
    finally:
        journal.put_nowait("closed")


def merged(found: TextFailing) -> Shown:
    return found.merged()


def handled(found: TextFailing) -> Recovered:
    return found | zero


def handled_on(found: TextFailing) -> Recovered:
    return found.on(str) | zero


def kept_merged(found: TextFailing) -> Shown:
    return (found >> kept(bool)).merged()


def chunked_merged(found: TextFailing) -> Stream[FrozenList[int] | str]:
    return found.chunked(2).merged()


def mapped_merged(found: TextFailing) -> Shown:
    return (found >> doubled).merged()


type Ending = Callable[[TextFailing], Stream[object]]


@pytest.mark.parametrize(
    ("ending", "expected"),
    [
        (merged, (1, "bad")),
        (handled, (1, 0)),
        (handled_on, (1, 0)),
        (kept_merged, (1, "bad")),
        (chunked_merged, (FrozenList(1), "bad")),
        (mapped_merged, (2, "bad")),
    ],
)
def test_every_stream_ends_at_its_first_failure_and_closes_its_source(
    ending: Ending,
    expected: Sequence[object],
) -> None:
    journal: Journal = Queue()
    found = stream(bad_in_the_middle)(journal)
    assert (ending(found) ^ FrozenList > run) == Ok(FrozenList.of(expected))
    assert read(journal) == FrozenList("closed")


def test_each_run_starts_the_stream_again() -> None:
    journal: Journal = Queue()
    flow = (lines(journal, 3) >> parsed) ^ FrozenList
    assert (flow > run, flow > run) == (Ok(FrozenList(0, 1, 2)),) * 2


def test_a_step_may_return_a_value_a_result_an_effect_or_a_stream() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 3) >> parsed
    assert (
        (flow >> str) ^ FrozenList > run,
        (flow >> halved) ^ FrozenList > run,
        (flow >> twice) ^ FrozenList > run,
        (flow >> doubled) ^ FrozenList > run,
    ) == (
        Ok(FrozenList("0", "1", "2")),
        Err("1 is odd"),
        Ok(FrozenList(0, 0, 1, 1, 2, 2)),
        Ok(FrozenList(0, 2, 4)),
    )


def test_grouping_steps_preserves_the_rows_of_an_inner_stream() -> None:
    rows = FrozenList(1, 2)
    expand = step(twice)
    _ = assert_type(rows >> expand, Stream[int])
    _ = assert_type(range(2) >> expand, Stream[int])
    inline = rows >> twice >> str
    named = rows >> (expand >> str)
    _ = assert_type(named, Stream[str])
    expected = Ok(FrozenList("1", "1", "2", "2"))
    assert (inline ^ FrozenList > run) == (named ^ FrozenList > run) == expected


def odd_dropped(number: int) -> Stream[int]:
    return streamed(()) if number % 2 else streamed((number,))


def test_a_step_that_returns_no_values_drops_the_value() -> None:
    assert ((streamed(range(5)) >> odd_dropped) ^ FrozenList > run) == Ok(
        FrozenList(0, 2, 4)
    )


def test_a_step_that_returns_a_stream_flattens_inside_scoped() -> None:
    journal: Journal = Queue()
    held = stream_scope(streamed((2,)) >> partial(_resource_lines, journal))
    _ = assert_type(held, Held)
    assert (held ^ FrozenList > run) == Ok(FrozenList("held 0", "held 1"))
    assert read(journal) == FrozenList("open held", "close held")


def test_or_carries_on_with_the_handler_stream_after_a_failure() -> None:
    journal: Journal = Queue()
    assert (
        (lines(journal, 10) >> parsed | none_left) ^ FrozenList > run
    ) == Ok(FrozenList(0, 1, 2, 3, 4, -1))


def test_on_handles_only_its_kind_of_failure() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed
    assert (
        (flow.on(str) | zero) ^ FrozenList > run,
        (flow.on(Unreadable) | none_left) ^ FrozenList > run,
    ) == (Ok(FrozenList(0, 1, 2, 3, 4, 0)), Err("five"))


def test_or_takes_a_value_as_the_rest_of_the_stream() -> None:
    journal: Journal = Queue()
    assert ((lines(journal, 10) | repr) ^ FrozenList > run) == Ok(
        FrozenList(*(f"{n}" for n in range(7)), "Unreadable(line=7)")
    )


def test_merged_ends_with_the_failure_as_a_value() -> None:
    journal: Journal = Queue()
    assert ((lines(journal, 10) >> parsed).merged() ^ FrozenList > run) == Ok(
        FrozenList(0, 1, 2, 3, 4, "five")
    )


def test_union_keeps_duplicate_events_from_both_sources() -> None:
    events = streamed((1, 1)) + streamed((1, 2))
    assert sorted((events ^ FrozenList > run).value) == [1, 1, 1, 2]


def test_failing_as_converts_the_failure() -> None:
    journal: Journal = Queue()
    assert (
        (lines(journal, 10) >> parsed).failing_as(repr) ^ FrozenList > run
    ) == Err("'five'")


def test_on_success_and_on_failure_see_each_value_and_the_failure() -> None:
    journal: Journal = Queue()
    seen: Journal = Queue()
    noted = partial(_noted, seen)
    flow = (lines(journal, 3) >> parsed).on_success(noted).on_failure(noted)
    assert (flow ^ FrozenList > run) == Ok(FrozenList(0, 1, 2))
    failing = (lines(journal, 10) >> parsed).on_failure(noted)
    assert (failing ^ FrozenList > run) == Err("five")
    assert read(seen) == FrozenList("0", "1", "2", "five")


def test_on_success_fails_with_the_failure_of_its_step() -> None:
    assert (streamed((2, 3, 4)).on_success(halved) ^ FrozenList > run) == Err(
        "3 is odd"
    )


def _noted(seen: Journal, value: object) -> Ok[None]:
    seen.put_nowait(f"{value}")
    return Ok(None)


def test_union_gives_each_value_as_soon_as_either_side_produces_it() -> None:
    journal: Journal = Queue()
    merged = ticks(journal, "a", every=1, total=3) + ticks(
        journal, "b", every=1.4, total=2
    )
    assert (merged ^ FrozenList > run(clock=TestClock())) == Ok(
        FrozenList("a0", "b0", "a1", "b1", "a2")
    )


def test_union_stops_reading_both_sides_when_the_consumer_stops() -> None:
    journal: Journal = Queue()
    merged = endless(journal, "left") + endless(journal, "right")
    assert len((merged ^ taken(3) ^ FrozenList > run).value) == 3
    seen = read(journal)
    assert {"closed left", "closed right"} <= set(seen)
    assert len(seen) < 12


def test_union_ends_at_the_first_failure() -> None:
    journal: Journal = Queue()
    merged = (lines(journal, 10) >> parsed) + endless(journal, "right")
    assert (merged ^ FrozenList > run) == Err("five")
    assert "closed right" in read(journal)


def test_union_keeps_the_cancellation_of_its_consumer() -> None:
    journal: Journal = Queue()
    merged = ticks(journal, "a", every=10, total=3) + ticks(
        journal, "b", every=10, total=3
    )
    limited = (merged ^ FrozenList).limited(seconds=1)
    assert (limited > run(clock=TestClock())) == Err(TimedOut(seconds=1))
    assert set(read(journal)) == {"closed a", "closed b"}


def test_union_waits_for_registered_cleanup_when_its_scope_is_cancelled() -> (
    None
):
    started = Event()
    cleaned = Event()

    @stream
    async def source() -> AsyncGenerator[Result[int, Never]]:
        started.set()
        yield await sleep(10, Ok(1))

    @effect
    async def cleanup() -> Ok[None]:
        await sleep(0)
        return Ok(cleaned.set())

    @effect
    async def observe_cancelled_scope() -> Ok[None]:
        with move_on_after(1) as limit:
            _ = await (
                (source().ensuring(cleanup()) + streamed(())) ^ FrozenList
            )
        assert limit.cancel_called
        assert started.is_set()
        assert cleaned.is_set()
        return Ok(None)

    assert (observe_cancelled_scope() > run(clock=TestClock())) == Ok(None)


def test_paused_union_keeps_at_most_one_undelivered_item_per_source() -> None:
    journal: Journal = Queue()

    @effect
    async def paused() -> Result[OrderedSequence[str], Never]:
        merged = endless(journal, "left") + endless(journal, "right")
        async with merged.subscribed() as items:
            _ = await anext(items)
            await sleep(1)
            return Ok(read(journal))

    seen = (paused() > run(clock=TestClock())).value
    assert set(seen) in (
        {"left 0", "left 1", "right 0"},
        {"left 0", "right 0", "right 1"},
    )
    assert set(read(journal)) == {"closed left", "closed right"}


def test_early_stop_closes_nested_unions_after_flattening() -> None:
    journal: Journal = Queue()

    def paired(number: int) -> Stream[int]:
        return (
            endless(journal, "left") + endless(journal, "right")
        ) >> partial(add, number)

    source = (streamed((1,)) + streamed((2,))) >> paired
    assert len((source ^ taken(1) ^ FrozenList > run).value) == 1
    assert {"closed left", "closed right"} <= set(read(journal))


def test_flattened_union_can_be_pulled_under_a_local_cancel_scope() -> None:
    journal: Journal = Queue()

    def nested(_: int) -> Stream[int]:
        return endless(journal, "left") + endless(journal, "right")

    @effect
    async def one() -> Result[int, Never]:
        async with (streamed((1,)) >> nested).subscribed() as items:
            with move_on_after(1):
                return await anext(items)
        return Ok(-1)

    assert (one() > run(clock=TestClock())) == Ok(0)
    assert {"closed left", "closed right"} <= set(read(journal))


def test_closing_a_subscription_joins_a_producer_after_pull_timeout() -> None:
    cleaned = Event()

    @stream
    async def source() -> AsyncGenerator[Result[int, Never]]:
        yield await sleep(10, Ok(1))

    @effect
    async def cleanup() -> Ok[None]:
        await sleep(0)
        return Ok(cleaned.set())

    @effect
    async def stop() -> Ok[None]:
        async with source().ensuring(cleanup()).subscribed() as items:
            with move_on_after(1) as limit:
                _ = await anext(items)
            assert limit.cancel_called
        assert cleaned.is_set()
        return Ok(None)

    bounded = stop().limited(seconds=5)
    assert (bounded > run(clock=TestClock())) == Ok(None)


def test_subscription_propagates_a_sources_transport_failure() -> None:
    failure = EndOfStream()

    @stream
    async def broken() -> AsyncGenerator[Result[int, Never]]:
        yield await sleep(0, Ok(1))
        raise failure

    with pytest.raises(EndOfStream) as raised:
        _ = broken().limited(seconds=1) ^ FrozenList > run(clock=TestClock())
    assert raised.value is failure


def test_stream_limit_preserves_an_upstream_timeout_defect() -> None:
    problem = TimeoutError()

    @effect
    async def defective(_: int) -> Ok[int]:
        await sleep(0)
        raise problem

    limited = (streamed((1,)) >> defective).limited(seconds=1)
    with pytest.raises(TimeoutError) as crash:
        _ = limited ^ FrozenList > run(clock=TestClock())
    assert crash.value is problem


def test_union_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(BrokenError) as raised:
        _ = (crashing() + streamed((5,))) ^ FrozenList > run
    assert raised.value == BrokenError(reason="crashed")


def contains_defect(wanted: BrokenError, found: BrokenError) -> bool:
    return found is wanted


def test_union_preserves_both_producer_defects() -> None:
    ready = Event()
    started = Event()
    failures = (BrokenError(reason="left"), BrokenError(reason="right"))

    @stream
    async def waiting() -> AsyncGenerator[Result[int, Never]]:
        started.set()
        yield await sleep(10, Ok(1))

    @stream
    async def later() -> AsyncGenerator[Result[int, Never]]:
        _ = await started.wait()
        ready.set()
        yield await sleep(10, Ok(2))

    @effect
    async def fail(error: BrokenError) -> Result[None, Never]:
        _ = await ready.wait()
        raise error

    left, right = failures
    merged = waiting().ensuring(fail(left)) + later().ensuring(fail(right))
    from_left = partial(contains_defect, left)
    from_right = partial(contains_defect, right)
    with pytest.RaisesGroup(
        pytest.RaisesExc(BrokenError, check=from_left),
        pytest.RaisesExc(BrokenError, check=from_right),
    ):
        _ = merged ^ taken(1) ^ FrozenList > run(clock=TestClock())


def test_limited_ends_with_timed_out_after_its_total_pull_time() -> None:
    journal: Journal = Queue()
    flow = ticks(journal, "t", every=1, total=10).limited(seconds=2.5)
    assert (flow ^ FrozenList > run(clock=TestClock())) == Err(
        TimedOut(seconds=2.5)
    )
    assert (flow ^ taken(2) ^ FrozenList > run(clock=TestClock())) == Ok(
        FrozenList("t0", "t1")
    )
    assert read(journal) == FrozenList.of(("closed t",) * 2)


def test_ensuring_runs_the_cleanup_at_the_end_and_at_an_early_stop() -> None:
    journal: Journal = Queue()
    cleanup = settled(Ok(None)).on_success(partial(_noted, journal))
    flow = streamed((1, 2, 3)).ensuring(cleanup)
    assert (flow ^ FrozenList > run, flow ^ taken(1) ^ FrozenList > run) == (
        Ok(FrozenList(1, 2, 3)),
        Ok(FrozenList(1)),
    )
    assert read(journal) == FrozenList("None", "None")


def test_taken_stops_after_its_count_and_closes_the_source() -> None:
    journal: Journal = Queue()
    assert (lines(journal, 10) ^ taken(2) ^ FrozenList > run) == Ok(
        FrozenList("0", "1")
    )
    assert read(journal) == FrozenList("read 0", "read 1", "closed")
    assert (lines(journal, 10) ^ taken(0) ^ FrozenList > run) == Ok(
        FrozenList()
    )


def is_even(number: int) -> bool:
    return number % 2 == 0


def test_kept_drops_the_values_its_test_refuses() -> None:
    assert (streamed(range(6)) >> kept(is_even) ^ FrozenList > run) == Ok(
        FrozenList(0, 2, 4)
    )


def test_until_stops_at_the_first_match_and_keeps_it() -> None:
    journal: Journal = Queue()
    assert (endless(journal, "n") ^ until(is_even) ^ FrozenList > run) == Ok(
        FrozenList(0)
    )
    assert (streamed((1, 3, 4, 5)) ^ until(is_even) ^ FrozenList > run) == Ok(
        FrozenList(1, 3, 4)
    )


def test_chunked_groups_values_and_keeps_a_partial_chunk_before_a_failure() -> (
    None
):
    journal: Journal = Queue()
    assert (streamed(range(5)).chunked(2) ^ FrozenList > run) == Ok(
        FrozenList(FrozenList(0, 1), FrozenList(2, 3), FrozenList(4))
    )
    chunks = (lines(journal, 10) >> parsed).chunked(4)
    assert (
        chunks ^ fold(FrozenList[Sequence[int]], step=_appended) > run
    ) == Err("five")
    assert ((chunks | str) ^ FrozenList > run) == Ok(
        FrozenList(FrozenList(0, 1, 2, 3), FrozenList(4), "five")
    )


def _appended(
    held: Sequence[Sequence[int]],
    chunk: Sequence[int],
) -> FrozenList[Sequence[int]]:
    return FrozenList(*held, chunk)


def test_folded_and_drained_end_a_stream_in_an_effect() -> None:
    journal: Journal = Queue()
    assert (
        streamed(range(5)) ^ fold(int, step=add) > run,
        (lines(journal, 10) >> parsed) ^ drain() > run,
        streamed(range(5)) ^ drain() > run,
    ) == (Ok(10), Err("five"), Ok(None))


@stream
async def produced(journal: Journal) -> AsyncGenerator[Result[int, Never]]:
    for number in range(3):
        journal.put_nowait(f"produced {number}")
        yield await sleep(0, Ok(number))


def logged_sum(total: int, number: int, *, journal: Journal) -> int:
    journal.put_nowait(f"folded {number}")
    return total + number


def test_folded_steps_each_value_as_it_is_produced() -> None:
    journal: Journal = Queue()
    step = partial(logged_sum, journal=journal)
    assert (produced(journal) ^ fold(int, step=step) > run) == Ok(3)
    assert read(journal) == FrozenList(
        "produced 0",
        "folded 0",
        "produced 1",
        "folded 1",
        "produced 2",
        "folded 2",
    )


def test_folded_is_the_failure_that_ends_the_stream_midway() -> None:
    journal: Journal = Queue()
    numbers = lines(journal, 10) >> parsed
    assert (numbers ^ fold(int, step=add) > run) == Err("five")
    assert read(journal)[-2:] == FrozenList("read 5", "closed")


def exploding(_: int) -> Stream[int]:
    raise BrokenError(reason="step")


def test_mapping_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(BrokenError) as raised:
        _ = streamed((1, 2)) >> exploding ^ FrozenList > run
    assert raised.value == BrokenError(reason="step")
    with pytest.raises(BrokenError):
        _ = crashing() >> twice ^ FrozenList > run


def opened(journal: Journal, name: str) -> Effect[str, OSError, Scope]:
    return entered(partial(_handle, journal, name), catching=OSError)


def _handle(journal: Journal, name: str) -> _Handle:
    return _Handle(journal=journal, name=name)


@stateful
class _Handle:
    journal: Journal
    name: str

    async def __aenter__(self) -> str:
        self.journal.put_nowait(f"open {self.name}")
        return await sleep(0, self.name)

    async def __aexit__(self, *_: object) -> None:
        self.journal.put_nowait(f"close {self.name}")


def _resource_lines(
    journal: Journal,
    total: int,
) -> Stream[str, OSError, Scope]:
    return streamed(opened(journal, "held")) >> partial(_numbered, total=total)


def _numbered(name: str, *, total: int) -> Stream[str]:
    return streamed(FrozenList.of(f"{name} {n}" for n in range(total)))


def test_scoped_releases_when_the_stream_ends_or_stops_early() -> None:
    journal: Journal = Queue()
    held = stream_scope(_resource_lines(journal, 3))
    assert (held ^ taken(1) ^ FrozenList > run) == Ok(FrozenList("held 0"))
    assert read(journal) == FrozenList("open held", "close held")
    assert (held ^ FrozenList > run) == Ok(
        FrozenList("held 0", "held 1", "held 2")
    )
    assert read(journal) == FrozenList("open held", "close held")


def test_scoped_releases_when_its_consumer_is_cancelled() -> None:
    journal: Journal = Queue()
    held = stream_scope(
        _resource_lines(journal, 3)
        >> partial(ticks, journal, every=10, total=1)
    )
    limited = (held ^ FrozenList).limited(seconds=1)
    assert (limited > run(clock=TestClock())) == Err(TimedOut(seconds=1))
    assert read(journal) == FrozenList(
        "open held", "closed held 0", "close held"
    )


def test_run_releases_a_resource_at_exit() -> None:
    journal: Journal = Queue()
    assert (opened(journal, "one") > run) == Ok("one")
    assert read(journal) == FrozenList("open one", "close one")


def _joined_fork(fork: Fork[int, str]) -> Effect[int, str | Cancelled]:
    return fork.joined()


def _forked_half(number: int) -> Effect[int, str | Cancelled, Scope]:
    return halved(number).forked() >> _joined_fork


def test_forked_works_inside_a_scoped_stream() -> None:
    flow = stream_scope(streamed((2, 4)) >> _forked_half)
    _ = assert_type(flow, ScopedHalf)
    assert (flow ^ FrozenList > run) == Ok(FrozenList(1, 2))


type Spans = Queue[Span]


@effect
async def queued(span: Span, *, spans: Spans) -> Result[None, Never]:
    spans.put_nowait(span)
    return await sleep(0, Ok(None))


def recorded[T, E](
    found: Effect[T, E, Tracer],
) -> tuple[Result[T, E], FrozenList[Span]]:
    spans: Spans = Queue()
    result = (
        Tracer.provides(partial(queued, spans=spans)).provide(
            found.traced("outer")
        )
        > run
    )
    return result, FrozenList.of(
        spans.get_nowait() for _ in range(spans.qsize())
    )


def named(spans: Sequence[Span], name: str) -> OrderedSequence[Span]:
    return FrozenList.of(span for span in spans if span.name == name)


def step_doubled(number: int) -> Effect[int, Never, Tracer]:
    return doubled(number).traced("step")


def test_traced_is_the_parent_of_the_effects_inside_it() -> None:
    flow = (streamed(range(3)) >> step_doubled).traced("stream")
    result, spans = recorded(flow ^ FrozenList)
    [outer], [traced] = named(spans, "outer"), named(spans, "stream")
    steps = named(spans, "step")
    assert result == Ok(FrozenList(0, 2, 4))
    assert {step.parent_id for step in steps} == {traced.span_id}
    assert len(steps) == 3
    assert traced.parent_id == outer.span_id
    assert len({span.trace_id for span in spans}) == 1
    assert traced.ending == Succeeded()
    assert FrozenList.of(span.name for span in spans) == (
        FrozenList("step", "step", "step", "stream", "outer")
    )
    assert (
        outer.started_ns
        <= traced.started_ns
        <= min(step.started_ns for step in steps)
    )


def test_traced_is_exported_once_with_success_at_an_early_stop() -> None:
    flow = (streamed(range(3)) >> step_doubled).traced("stream")
    result, spans = recorded(flow ^ taken(1) ^ FrozenList)
    [traced], [outer] = named(spans, "stream"), named(spans, "outer")
    assert result == Ok(FrozenList(0))
    assert traced.ending == Succeeded()
    assert "error.type" not in traced.attributes
    assert traced.ended_ns <= outer.ended_ns


def test_traced_ends_with_the_failure_of_the_stream() -> None:
    journal: Journal = Queue()
    result, spans = recorded(
        (lines(journal, 10) >> parsed).traced("stream") ^ FrozenList
    )
    [traced] = named(spans, "stream")
    assert result == Err("five")
    assert traced.ending == Failed(error_type="str")
    assert traced.attributes.get("error.type") == "str"


def test_traced_ends_with_a_defect_when_the_stream_crashes() -> None:
    spans: Spans = Queue()
    flow = Tracer.provides(partial(queued, spans=spans)).provide(
        crashing().traced("stream") ^ FrozenList
    )
    with pytest.raises(BrokenError):
        _ = flow > run
    [traced] = named(FrozenList(spans.get_nowait()), "stream")
    assert traced.ending == Defect(exception=BrokenError(reason="crashed"))


@effect
async def pulled_by_hand() -> Result[None, Never]:
    flow = (streamed(range(3)) >> step_doubled).traced("stream")
    _ = await annotated({"before": True})
    async with flow.subscribed() as items:
        _ = await anext(items)
        _ = await annotated({"between.1": True})
        _ = await anext(items)
        _ = await annotated({"between.2": True})
        _ = await doubled(0).traced("consumer")
    return await annotated({"after": True})


def test_traced_leaves_the_consumer_outside_the_span_between_pulls() -> None:
    scope: Effect[None] = _subscription.effect_scope(pulled_by_hand())
    _, spans = recorded(scope)
    [outer], [traced] = named(spans, "outer"), named(spans, "stream")
    [consumer] = named(spans, "consumer")
    probes = {"before", "between.1", "between.2", "after"}
    assert probes <= outer.attributes.keys()
    assert not probes & traced.attributes.keys()
    assert consumer.parent_id == outer.span_id
    assert traced.ending == Succeeded()


def test_cleanup_at_an_early_stop_runs_inside_the_span() -> None:
    cleanup = doubled(0).traced("cleanup")
    flow = (
        (streamed(range(5)) >> step_doubled).ensuring(cleanup).traced("stream")
    )
    _, spans = recorded(flow ^ taken(1) ^ FrozenList)
    [traced], [cleaned] = named(spans, "stream"), named(spans, "cleanup")
    assert cleaned.parent_id == traced.span_id


def test_steps_after_traced_are_outside_its_span() -> None:
    flow = streamed(range(2)).traced("stream") >> step_doubled
    _, spans = recorded(flow ^ FrozenList)
    [outer] = named(spans, "outer")
    assert {step.parent_id for step in named(spans, "step")} == {outer.span_id}


def test_union_runs_both_sides_inside_the_span() -> None:
    left = streamed(range(2)) >> step_doubled
    flow = (left + (streamed(range(2, 4)) >> step_doubled)).traced("stream")
    _, spans = recorded(flow ^ FrozenList)
    [traced] = named(spans, "stream")
    steps = named(spans, "step")
    assert len(steps) == 4
    assert {step.parent_id for step in steps} == {traced.span_id}


def test_a_traced_union_stopped_early_is_exported_once_with_success() -> None:
    left = streamed(range(50)) >> step_doubled
    flow = (left + (streamed(range(50, 100)) >> step_doubled)).traced("stream")
    result, spans = recorded(flow ^ taken(2) ^ FrozenList)
    [traced] = named(spans, "stream")
    assert len(result.merged().value) == 2
    assert traced.ending == Succeeded()


def test_traced_ends_cancelled_when_its_consumer_is_cancelled() -> None:
    journal: Journal = Queue()
    spans: Spans = Queue()
    flow = ticks(journal, "t", every=10, total=2).traced("stream") ^ FrozenList
    limited = (
        Tracer
        .provides(partial(queued, spans=spans))
        .provide(flow)
        .limited(seconds=1)
    )
    assert (limited > run(clock=TestClock())) == Err(TimedOut(seconds=1))
    [traced] = named(FrozenList(spans.get_nowait()), "stream")
    assert traced.attributes.get("std.cancelled") is True


type ScopedHalf = Stream[int, str | Cancelled]

type FileLines = Stream[str, OSError | Malformed]


def test_file_lines_joins_lines_that_span_blocks(tmp_path: Path) -> None:
    path = tmp_path / "lines.txt"
    _ = path.write_text("first line\n\nsecond\nlast", encoding="utf-8")
    flow = file_lines(path, block_size=4)
    _ = assert_type(flow, FileLines)
    assert (flow ^ FrozenList > run) == Ok(
        FrozenList("first line", "", "second", "last")
    )


@pytest.mark.parametrize("block_size", [1, 2, 3, 8, 64])
def test_file_lines_preserves_utf8_and_universal_newlines(
    tmp_path: Path,
    block_size: int,
) -> None:
    path = tmp_path / "lines"
    _ = path.write_bytes("å\r\n日\r\r\n🌍\nlast".encode())
    assert (file_lines(path, block_size=block_size) ^ FrozenList > run) == Ok(
        FrozenList("å", "日", "", "🌍", "last")
    )


@pytest.mark.parametrize("bad", [b"\xff\n", b"\xc3"])
def test_file_lines_reports_the_absolute_byte_once(
    tmp_path: Path,
    bad: bytes,
) -> None:
    path = tmp_path / "malformed"
    prefix = b"1\n" * 5000 + "å".encode()
    _ = path.write_bytes(prefix + bad)
    expected = Err(Malformed(message=f"{path}: Invalid UTF-8 at byte 10002"))
    assert (file_lines(path, block_size=4096) ^ drain() > run) == expected
    assert not (_held(path) > run).value


@pytest.mark.parametrize("block_size", [1, 5, 64])
def test_file_lines_recovers_after_the_valid_prefix(
    tmp_path: Path,
    block_size: int,
) -> None:
    path = tmp_path / "malformed"
    _ = path.write_bytes(b"good\r\n\xc3\xa5\xff")
    lines = file_lines(path, block_size=block_size)
    assert (lines ^ taken(1) ^ FrozenList > run) == Ok(FrozenList("good"))
    recovered = lines.on(Malformed) | Ok("bad")
    _ = assert_type(recovered, Stream[str, OSError])
    assert (recovered ^ FrozenList > run) == Ok(FrozenList("good", "bad"))
    assert (lines ^ FrozenList > run) == Err(
        Malformed(message=f"{path}: Invalid UTF-8 at byte 8")
    )
    assert not (_held(path) > run).value


def test_file_lines_closes_the_descriptor_on_cancellation(
    tmp_path: Path,
) -> None:
    path = tmp_path / "waiting"
    _ = path.write_bytes(b"first\nsecond")
    observed = Queue[bool]()

    @effect
    async def wait(_: str) -> Result[str, Never]:
        observed.put_nowait(_held_open(path))
        return await sleep(10, Ok("late"))

    work = file_lines(path) >> wait ^ FrozenList
    assert (work.limited(seconds=1) > run(clock=TestClock())) == Err(
        TimedOut(seconds=1)
    )
    assert observed.get_nowait()
    assert not (_held(path) > run).value


def test_file_lines_of_an_empty_file_is_empty(tmp_path: Path) -> None:
    path = tmp_path / "empty.txt"
    _ = path.write_text("", encoding="utf-8")
    assert (file_lines(path) ^ FrozenList > run) == Ok(FrozenList())


def test_file_lines_of_a_missing_file_fails_with_os_error(
    tmp_path: Path,
) -> None:
    match file_lines(tmp_path / "missing.txt") ^ FrozenList > run:
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected a missing file, got {other}")


def _held_open(path: Path) -> bool:
    return any(
        descriptor.readlink() == path
        for descriptor in Path("/proc/self/fd").iterdir()
        if descriptor.is_symlink()
    )


_checked_open: Final = blocking.step(_held_open)


def _held(path: Path) -> Effect[bool]:
    return path >> _checked_open


def _held_while_reading(path: Path, _: str) -> Effect[bool]:
    return _held(path)


def test_file_lines_closes_the_file_when_stopped_early(tmp_path: Path) -> None:
    path = tmp_path / "lines.txt"
    _ = path.write_text("one\ntwo\nthree\n", encoding="utf-8")
    lines = file_lines(path, block_size=2)
    assert (
        (lines >> partial(_held_while_reading, path)) ^ taken(1) ^ FrozenList
        > run
    ) == Ok(FrozenList.of((True,)))
    assert not (_held(path) > run).value


def noted_item(journal: Journal, item: str) -> str:
    journal.put_nowait(item)
    return item


def test_each_item_of_a_source_yields_to_the_event_loop() -> None:
    journal: Journal = Queue()
    letters = streamed(("a", "b")) >> partial(noted_item, journal) ^ drain()
    digits = streamed(("1", "2")) >> partial(noted_item, journal) ^ drain()
    _ = collected((letters, digits)) > run(core_limit=1)
    assert read(journal) == FrozenList("a", "1", "b", "2")


def test_a_stream_of_streams_keeps_its_items_until_a_step_joins_them() -> None:
    nested = streamed((streamed((1, 2)), streamed((3,))))
    kept = nested.on_success(Ok) | Ok(streamed((4,)))
    assert (
        kept >> counted ^ FrozenList > run,
        kept >> first_of ^ FrozenList > run,
    ) == (Ok(FrozenList(1, 1)), Ok(FrozenList(1, 3)))


def counted(_: Stream[int]) -> int:
    return 1


def first_of(found: Stream[int]) -> Stream[int]:
    return found >> kept(partial(ne, 2))


def incremented(number: int) -> int:
    return number + 1


def with_increment(numbers: Stream[int], _: int) -> Stream[int]:
    return numbers >> incremented


def test_a_stream_of_five_thousand_steps_runs() -> None:
    chain = reduce(with_increment, range(5_000), streamed((0, 1)))
    assert (chain ^ FrozenList > run) == Ok(FrozenList(5_000, 5_001))


def stopped_at(journal: Journal, limit: CancelScope, item: str) -> str:
    journal.put_nowait(f"stopped at {item}")
    limit.cancel()
    return item


@effect
async def stopped_between_steps(journal: Journal) -> Ok[None]:
    with move_on_after(1) as limit:
        stopped = streamed(("a", "b")) >> partial(stopped_at, journal, limit)
        _ = await (stopped >> partial(noted_item, journal) ^ drain())
    assert limit.cancel_called
    return Ok(None)


def test_an_interrupted_item_skips_its_remaining_steps() -> None:
    journal: Journal = Queue()
    assert (stopped_between_steps(journal) > run(core_limit=1)) == Ok(None)
    assert read(journal) == FrozenList("stopped at a")


def test_the_steps_of_one_item_run_before_another_stream_continues() -> None:
    journal: Journal = Queue()
    noted = partial(noted_item, journal)
    letters = streamed(("a", "b")) >> noted >> str.upper >> noted ^ drain()
    digits = streamed(("1", "2")) >> noted ^ drain()
    _ = collected((letters, digits)) > run(core_limit=1)
    assert read(journal) == FrozenList("a", "A", "1", "b", "B", "2")
