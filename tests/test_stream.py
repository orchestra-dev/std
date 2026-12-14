from asyncio import Queue, get_running_loop, sleep
from collections.abc import AsyncGenerator, Callable, Sequence
from functools import partial
from itertools import accumulate
from operator import add
from pathlib import Path
from typing import Final, Never, assert_type, final

import pytest

from std.collections import FrozenList
from std.effect import (
    Clock,
    Effect,
    Failed,
    Fork,
    Scope,
    Span,
    Succeeded,
    TimedOut,
    Tracer,
    annotated,
    each,
    effect,
    entered,
    settled,
    threaded,
)
from std.record import error, record, stateful
from std.result import Defect, Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import Stream, file_lines, scoped, stream, streamed

type Journal = Queue[str]


def read(journal: Journal) -> FrozenList[str]:
    return FrozenList(journal.get_nowait() for _ in range(journal.qsize()))


@final
@record
class Unreadable:
    line: int


@final
@error
class BrokenError(Exception):
    reason: str


@stream
async def lines(
    journal: Journal, total: int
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
    journal: Journal, label: str, *, every: float, total: int
) -> AsyncGenerator[Result[str, Never]]:
    try:
        for number in range(total):
            yield await sleep(every, Ok(f"{label}{number}"))
    finally:
        journal.put_nowait(f"closed {label}")


@stream
async def endless(
    journal: Journal, label: str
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


def clocked(number: int) -> Effect[int, Never, Clock]:
    return Clock.need() >> Ok(number)


type Numbers = Stream[int, Unreadable | str]
type Recovered = Stream[int, Never]
type UnreadableOnly = Stream[int, Unreadable]
type TextFailing = Stream[int, str]
type Paired = Stream[tuple[int, str], Unreadable | str]
type Merged = Stream[int | str, Unreadable | str]
type PairedHalves = Stream[tuple[int, int], Unreadable | str]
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
    _ = assert_type(flow >> settled(Ok(1)), Numbers)
    _ = assert_type(flow | none_left, Recovered)
    _ = assert_type(flow.on(str) | zero, UnreadableOnly)
    _ = assert_type(flow.on(Unreadable) | none_left, TextFailing)
    _ = assert_type(flow & lines(journal, 3), Paired)
    _ = assert_type(flow.interleave_with(lines(journal, 3)), Merged)
    _ = assert_type(flow & halved(2), PairedHalves)
    _ = assert_type(flow.interleave_with(parsed("1")), Numbers)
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
    _ = assert_type(flow.ensuring(Clock.need()), Clocked)
    _ = assert_type(flow.traced("flow"), TracedNumbers)


def test_shaping_and_endings_keep_failures_and_services() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed >> clocked
    _ = assert_type(flow.taken(3), Clocked)
    _ = assert_type(flow.kept(bool), Clocked)
    _ = assert_type(flow.until(bool), Clocked)
    _ = assert_type(flow.chunked(2), Chunks)
    _ = assert_type(flow.each(halved, at_once=2), Clocked)
    _ = assert_type(flow.each(twice, at_once=2), Clocked)
    _ = assert_type(flow.collected(), CollectedNumbers)
    _ = assert_type(flow.folded(0, step=add), FoldedNumbers)
    _ = assert_type(flow.drained(), DrainedNumbers)
    _ = assert_type(flow.chunked(2) >> each(doubled, at_once=2), Chunks)


def test_streamed_takes_values_effects_results_and_streams() -> None:
    _ = assert_type(streamed(range(2)), Values)
    _ = assert_type(streamed(halved(2)), TextFailing)
    _ = assert_type(streamed(parsed("1")), TextFailing)
    _ = assert_type(streamed(streamed(range(1))), Values)
    assert (
        run(streamed((1, 2)).collected()),
        run(streamed(halved(4)).collected()),
        run(streamed(parsed("5")).collected()),
        run(streamed(()).collected()),
    ) == (
        Ok(FrozenList((1, 2))),
        Ok(FrozenList((2,))),
        Err("five"),
        Ok(FrozenList()),
    )


def test_a_stream_ends_at_its_first_failure_and_closes_its_source() -> None:
    journal: Journal = Queue()
    assert run((lines(journal, 10) >> parsed).collected()) == Err("five")
    assert read(journal) == FrozenList((
        *(f"read {n}" for n in range(6)),
        "closed",
    ))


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
    return found.kept(bool).merged()


def chunked_merged(found: TextFailing) -> Stream[FrozenList[int] | str]:
    return found.chunked(2).merged()


def taken_merged(found: TextFailing) -> Shown:
    return found.taken(3).merged()


def each_merged(found: TextFailing) -> Shown:
    return found.each(doubled, at_once=2).merged()


type Ending = Callable[[TextFailing], Stream[object]]


@pytest.mark.parametrize(
    ("ending", "expected"),
    [
        (merged, (1, "bad")),
        (handled, (1, 0)),
        (handled_on, (1, 0)),
        (kept_merged, (1, "bad")),
        (chunked_merged, (FrozenList((1,)), "bad")),
        (taken_merged, (1, "bad")),
        (each_merged, (2, "bad")),
    ],
)
def test_every_stream_ends_at_its_first_failure_and_closes_its_source(
    ending: Ending, expected: Sequence[object]
) -> None:
    journal: Journal = Queue()
    built = (
        Stream(partial(bad_in_the_middle, journal)),
        stream(bad_in_the_middle)(journal),
    )
    assert (
        tuple(run(ending(found).collected()) for found in built)
        == (Ok(FrozenList(expected)),) * 2
    )
    assert read(journal) == FrozenList(("closed", "closed"))


def test_each_run_starts_the_stream_again() -> None:
    journal: Journal = Queue()
    flow = (lines(journal, 3) >> parsed).collected()
    assert (run(flow), run(flow)) == (Ok(FrozenList((0, 1, 2))),) * 2


def test_a_step_may_return_a_value_a_result_an_effect_or_a_stream() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 3) >> parsed
    assert (
        run((flow >> str).collected()),
        run((flow >> halved).collected()),
        run((flow >> twice).collected()),
        run((flow >> Ok(9)).collected()),
    ) == (
        Ok(FrozenList(("0", "1", "2"))),
        Err("1 is odd"),
        Ok(FrozenList((0, 0, 1, 1, 2, 2))),
        Ok(FrozenList((9, 9, 9))),
    )


def odd_dropped(number: int) -> Stream[int]:
    return streamed(()) if number % 2 else streamed((number,))


def test_a_step_that_returns_no_values_drops_the_value() -> None:
    assert run((streamed(range(5)) >> odd_dropped).collected()) == Ok(
        FrozenList((0, 2, 4))
    )


def test_a_step_that_returns_a_stream_flattens_inside_scoped() -> None:
    journal: Journal = Queue()
    held = scoped(streamed((2,)) >> partial(_resource_lines, journal))
    _ = assert_type(held, Held)
    assert run(held.collected()) == Ok(FrozenList(("held 0", "held 1")))
    assert read(journal) == FrozenList(("open held", "close held"))


def test_or_carries_on_with_the_handler_stream_after_a_failure() -> None:
    journal: Journal = Queue()
    assert run((lines(journal, 10) >> parsed | none_left).collected()) == Ok(
        FrozenList((0, 1, 2, 3, 4, -1))
    )


def test_on_handles_only_its_kind_of_failure() -> None:
    journal: Journal = Queue()
    flow = lines(journal, 10) >> parsed
    assert (
        run((flow.on(str) | zero).collected()),
        run((flow.on(Unreadable) | none_left).collected()),
    ) == (Ok(FrozenList((0, 1, 2, 3, 4, 0))), Err("five"))


def test_or_takes_a_value_as_the_rest_of_the_stream() -> None:
    journal: Journal = Queue()
    assert run((lines(journal, 10) | repr).collected()) == Ok(
        FrozenList((*(f"{n}" for n in range(7)), "Unreadable(line=7)"))
    )


def test_merged_ends_with_the_failure_as_a_value() -> None:
    journal: Journal = Queue()
    assert run((lines(journal, 10) >> parsed).merged().collected()) == Ok(
        FrozenList((0, 1, 2, 3, 4, "five"))
    )


def test_plus_gives_all_of_the_first_stream_then_the_second() -> None:
    journal: Journal = Queue()
    joined = (lines(journal, 3) >> parsed) + streamed(("x",))
    assert run(joined.collected()) == Ok(FrozenList((0, 1, 2, "x")))


def test_plus_never_starts_the_second_after_the_first_fails() -> None:
    journal: Journal = Queue()
    second: Journal = Queue()
    joined = (lines(journal, 10) >> parsed) + lines(second, 3)
    assert run(joined.collected()) == Err("five")
    assert read(second) == FrozenList[str]()


def test_failing_as_converts_the_failure() -> None:
    journal: Journal = Queue()
    assert run(
        (lines(journal, 10) >> parsed).failing_as(repr).collected()
    ) == Err("'five'")


def test_on_success_and_on_failure_see_each_value_and_the_failure() -> None:
    journal: Journal = Queue()
    seen: Journal = Queue()
    noted = partial(_noted, seen)
    flow = (lines(journal, 3) >> parsed).on_success(noted).on_failure(noted)
    assert run(flow.collected()) == Ok(FrozenList((0, 1, 2)))
    failing = (lines(journal, 10) >> parsed).on_failure(noted)
    assert run(failing.collected()) == Err("five")
    assert read(seen) == FrozenList(("0", "1", "2", "five"))


def test_on_success_fails_with_the_failure_of_its_step() -> None:
    assert run(streamed((2, 3, 4)).on_success(halved).collected()) == Err(
        "3 is odd"
    )


def _noted(seen: Journal, value: object) -> Ok[None]:
    seen.put_nowait(f"{value}")
    return Ok(None)


def test_both_pair_values_until_the_shorter_stream_ends() -> None:
    journal: Journal = Queue()
    paired = lines(journal, 3) & streamed((10, 20))
    assert run(paired.collected()) == Ok(FrozenList((("0", 10), ("1", 20))))
    assert read(journal) == FrozenList(("read 0", "read 1", "read 2", "closed"))


def test_both_end_at_the_failure_of_either_side() -> None:
    journal: Journal = Queue()
    assert run(
        (streamed((1, 2)) & (lines(journal, 10) >> parsed)).collected()
    ) == Ok(FrozenList(((1, 0), (2, 1))))
    assert run((streamed(range(9)) & halved(3)).collected()) == Err("3 is odd")


def test_race_gives_each_value_as_soon_as_either_side_produces_it() -> None:
    journal: Journal = Queue()
    merged = ticks(journal, "a", every=1, total=3).interleave_with(
        ticks(journal, "b", every=1.4, total=2)
    )
    assert run(merged.collected(), clock=TestClock()) == Ok(
        FrozenList(("a0", "b0", "a1", "b1", "a2"))
    )


def test_race_stops_reading_both_sides_when_the_consumer_stops() -> None:
    journal: Journal = Queue()
    merged = endless(journal, "left").interleave_with(endless(journal, "right"))
    assert len(run(merged.taken(3).collected()).value) == 3
    seen = read(journal)
    assert {"closed left", "closed right"} <= set(seen)
    assert len(seen) < 12


def test_race_ends_at_the_first_failure() -> None:
    journal: Journal = Queue()
    merged = (lines(journal, 10) >> parsed).interleave_with(
        endless(journal, "right")
    )
    assert run(merged.collected()) == Err("five")
    assert "closed right" in read(journal)


def test_race_keeps_the_cancellation_of_its_consumer() -> None:
    journal: Journal = Queue()
    merged = ticks(journal, "a", every=10, total=3).interleave_with(
        ticks(journal, "b", every=10, total=3)
    )
    limited = merged.collected().limited(seconds=1)
    assert run(limited, clock=TestClock()) == Err(TimedOut(seconds=1))
    assert set(read(journal)) == {"closed a", "closed b"}


def test_race_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(BrokenError) as raised:
        _ = run((crashing().interleave_with(streamed((5,)))).collected())
    assert raised.value == BrokenError(reason="crashed")


def test_limited_ends_with_timed_out_after_its_total_pull_time() -> None:
    journal: Journal = Queue()
    flow = ticks(journal, "t", every=1, total=10).limited(seconds=2.5)
    assert run(flow.collected(), clock=TestClock()) == Err(
        TimedOut(seconds=2.5)
    )
    assert run(flow.taken(2).collected(), clock=TestClock()) == Ok(
        FrozenList(("t0", "t1"))
    )
    assert read(journal) == FrozenList(("closed t",) * 2)


def test_ensuring_runs_the_cleanup_at_the_end_and_at_an_early_stop() -> None:
    journal: Journal = Queue()
    cleanup = settled(Ok(None)).on_success(partial(_noted, journal))
    flow = streamed((1, 2, 3)).ensuring(cleanup)
    assert (run(flow.collected()), run(flow.taken(1).collected())) == (
        Ok(FrozenList((1, 2, 3))),
        Ok(FrozenList((1,))),
    )
    assert read(journal) == FrozenList(("None", "None"))


def test_taken_stops_after_its_count_and_closes_the_source() -> None:
    journal: Journal = Queue()
    assert run(lines(journal, 10).taken(2).collected()) == Ok(
        FrozenList(("0", "1"))
    )
    assert read(journal) == FrozenList(("read 0", "read 1", "closed"))
    assert run(lines(journal, 10).taken(0).collected()) == Ok(FrozenList())


def is_even(number: int) -> bool:
    return number % 2 == 0


def test_kept_drops_the_values_its_test_refuses() -> None:
    assert run(streamed(range(6)).kept(is_even).collected()) == Ok(
        FrozenList((0, 2, 4))
    )


def test_until_stops_at_the_first_match_and_keeps_it() -> None:
    journal: Journal = Queue()
    assert run(endless(journal, "n").until(is_even).collected()) == Ok(
        FrozenList((0,))
    )
    assert run(streamed((1, 3, 4, 5)).until(is_even).collected()) == Ok(
        FrozenList((1, 3, 4))
    )


def test_chunked_groups_values_and_keeps_a_partial_chunk_before_a_failure() -> (
    None
):
    journal: Journal = Queue()
    assert run(streamed(range(5)).chunked(2).collected()) == Ok(
        FrozenList((FrozenList((0, 1)), FrozenList((2, 3)), FrozenList((4,))))
    )
    chunks = (lines(journal, 10) >> parsed).chunked(4)
    assert run(
        chunks.folded(FrozenList[Sequence[int]](), step=_appended)
    ) == Err("five")
    assert run((chunks | str).collected()) == Ok(
        FrozenList((FrozenList((0, 1, 2, 3)), FrozenList((4,)), "five"))
    )


def _appended(
    held: Sequence[Sequence[int]], chunk: Sequence[int]
) -> FrozenList[Sequence[int]]:
    return FrozenList((*held, chunk))


def test_folded_and_drained_end_a_stream_in_an_effect() -> None:
    journal: Journal = Queue()
    assert (
        run(streamed(range(5)).folded(0, step=add)),
        run((lines(journal, 10) >> parsed).drained()),
        run(streamed(range(5)).drained()),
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
    assert run(produced(journal).folded(0, step=step)) == Ok(3)
    assert read(journal) == FrozenList((
        "produced 0",
        "folded 0",
        "produced 1",
        "folded 1",
        "produced 2",
        "folded 2",
    ))


def test_folded_is_the_failure_that_ends_the_stream_midway() -> None:
    journal: Journal = Queue()
    numbers = lines(journal, 10) >> parsed
    assert run(numbers.folded(0, step=add)) == Err("five")
    assert read(journal)[-2:] == FrozenList(("read 5", "closed"))


type Event = tuple[str, int]


@effect
async def waited(number: int, *, log: Queue[Event]) -> Result[int, Never]:
    log.put_nowait(("started", number))
    await sleep(number)
    log.put_nowait(("ended", number))
    return Ok(number)


def events(log: Queue[Event]) -> FrozenList[Event]:
    return FrozenList(log.get_nowait() for _ in range(log.qsize()))


def most_at_once(found: Sequence[Event]) -> int:
    return max(accumulate(1 if kind == "started" else -1 for kind, _ in found))


def test_each_keeps_input_order_and_runs_no_more_than_its_bound() -> None:
    log = Queue[Event]()
    flow = streamed((3, 1, 2, 1, 1)).each(partial(waited, log=log), at_once=2)
    assert run(flow.collected(), clock=TestClock()) == Ok(
        FrozenList((3, 1, 2, 1, 1))
    )
    assert most_at_once(events(log)) == 2


slow_first: Final[FrozenList[int]] = FrozenList((100, *(1 for _ in range(11))))


def started_within(seconds: float, flow: Stream[int], log: Queue[Event]) -> int:
    assert run(flow.drained().limited(seconds=seconds), clock=TestClock()) == (
        Err(TimedOut(seconds=seconds))
    )
    return sum(kind == "started" for kind, _ in events(log))


def test_each_ahead_starts_jobs_past_a_slow_one_and_keeps_input_order() -> None:
    log = Queue[Event]()
    flow = streamed(slow_first).each(
        partial(waited, log=log), at_once=2, ahead=64
    )
    assert started_within(50, flow, log) == len(slow_first)
    assert run(flow.collected(), clock=TestClock()) == Ok(slow_first)


def test_each_without_ahead_looks_ahead_only_as_far_as_its_bound() -> None:
    log = Queue[Event]()
    flow = streamed(slow_first).each(partial(waited, log=log), at_once=2)
    assert started_within(50, flow, log) <= 3


@effect
async def started_then_slept(
    seconds: int, *, starts: Queue[float]
) -> Result[int, Never]:
    starts.put_nowait(get_running_loop().time())
    return await sleep(seconds, Ok(seconds))


def test_each_spaced_starts_its_jobs_that_far_apart() -> None:
    starts = Queue[float]()
    flow = streamed((1, 1, 1, 1)).each(
        partial(started_then_slept, starts=starts), at_once=4, spaced=5
    )
    assert run(flow.collected(), clock=TestClock()) == Ok(
        FrozenList((1, 1, 1, 1))
    )
    assert FrozenList(starts.get_nowait() for _ in range(4)) == FrozenList((
        0,
        5,
        10,
        15,
    ))


def test_each_rejects_running_less_than_one_at_once() -> None:
    with pytest.raises(ValueError, match="0"):
        _ = streamed((1,)).each(twice, at_once=0)


def test_each_rejects_looking_ahead_less_than_one() -> None:
    with pytest.raises(ValueError, match="0"):
        _ = streamed((1,)).each(twice, at_once=1, ahead=0)


def test_each_unordered_gives_values_as_they_finish() -> None:
    log = Queue[Event]()
    flow = streamed((3, 1, 2)).each(
        partial(waited, log=log), at_once=3, ordered=False
    )
    assert run(flow.collected(), clock=TestClock()) == Ok(FrozenList((1, 2, 3)))
    assert most_at_once(events(log)) == 3


def test_each_flattens_a_step_that_returns_a_stream() -> None:
    assert run(streamed((1, 2)).each(twice, at_once=2).collected()) == Ok(
        FrozenList((1, 1, 2, 2))
    )


def test_each_ends_at_the_first_failure_in_order() -> None:
    journal: Journal = Queue()
    assert run(
        streamed((4, 2, 3, 8)).each(halved, at_once=2).collected()
    ) == Err("3 is odd")
    flow = (lines(journal, 10) >> parsed).each(doubled, at_once=3)
    assert run((flow | str).collected()) == Ok(
        FrozenList((0, 2, 4, 6, 8, "five"))
    )


def test_an_early_stop_cancels_the_steps_in_flight() -> None:
    log = Queue[Event]()
    flow = streamed((1, 5, 5)).each(partial(waited, log=log), at_once=3)
    assert run(flow.taken(1).collected(), clock=TestClock()) == Ok(
        FrozenList((1,))
    )
    assert FrozenList(
        number for kind, number in events(log) if kind == "ended"
    ) == FrozenList((1,))


def exploding(_: int) -> Stream[int]:
    raise BrokenError(reason="step")


def test_each_raises_an_undeclared_exception_as_itself() -> None:
    with pytest.raises(BrokenError) as raised:
        _ = run(streamed((1, 2)).each(exploding, at_once=2).collected())
    assert raised.value == BrokenError(reason="step")
    with pytest.raises(BrokenError):
        _ = run(crashing().each(twice, at_once=2).collected())


def opened(journal: Journal, name: str) -> Effect[str, OSError, Scope]:
    return entered(partial(_handle, journal, name), catching=OSError)


def _handle(journal: Journal, name: str) -> _Handle:
    return _Handle(journal=journal, name=name)


@final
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
    journal: Journal, total: int
) -> Stream[str, OSError, Scope]:
    return streamed(opened(journal, "held")) >> partial(_numbered, total=total)


def _numbered(name: str, *, total: int) -> Stream[str]:
    return streamed(FrozenList(f"{name} {n}" for n in range(total)))


def test_scoped_releases_when_the_stream_ends_or_stops_early() -> None:
    journal: Journal = Queue()
    held = scoped(_resource_lines(journal, 3))
    assert run(held.taken(1).collected()) == Ok(FrozenList(("held 0",)))
    assert read(journal) == FrozenList(("open held", "close held"))
    assert run(held.collected()) == Ok(
        FrozenList(("held 0", "held 1", "held 2"))
    )
    assert read(journal) == FrozenList(("open held", "close held"))


def test_scoped_releases_when_its_consumer_is_cancelled() -> None:
    journal: Journal = Queue()
    held = scoped(
        _resource_lines(journal, 3)
        >> partial(ticks, journal, every=10, total=1)
    )
    limited = held.collected().limited(seconds=1)
    assert run(limited, clock=TestClock()) == Err(TimedOut(seconds=1))
    assert read(journal) == FrozenList((
        "open held",
        "closed held 0",
        "close held",
    ))


def test_scoped_still_scopes_an_effect() -> None:
    journal: Journal = Queue()
    assert run(scoped(opened(journal, "one"))) == Ok("one")
    assert read(journal) == FrozenList(("open one", "close one"))


def _joined_fork(fork: Fork[int, str]) -> Effect[int, str]:
    return fork.joined()


def _forked_half(number: int) -> Effect[int, str, Scope]:
    return halved(number).forked() >> _joined_fork


def test_forked_works_inside_a_scoped_stream() -> None:
    flow = scoped(streamed((2, 4)) >> _forked_half)
    _ = assert_type(flow, TextFailing)
    assert run(flow.collected()) == Ok(FrozenList((1, 2)))


type Spans = Queue[Span]


@effect
async def queued(span: Span, *, spans: Spans) -> Result[None, Never]:
    spans.put_nowait(span)
    return await sleep(0, Ok(None))


def recorded[T, E](
    found: Effect[T, E, Tracer],
) -> tuple[Result[T, E], FrozenList[Span]]:
    spans: Spans = Queue()
    result = run(
        Tracer.provides(partial(queued, spans=spans)).provide(
            found.traced("outer")
        )
    )
    return result, FrozenList(spans.get_nowait() for _ in range(spans.qsize()))


def named(spans: Sequence[Span], name: str) -> FrozenList[Span]:
    return FrozenList(span for span in spans if span.name == name)


def step_doubled(number: int) -> Effect[int, Never, Tracer]:
    return doubled(number).traced("step")


def test_traced_is_the_parent_of_the_effects_inside_it() -> None:
    flow = (streamed(range(3)) >> step_doubled).traced("stream")
    result, spans = recorded(flow.collected())
    (outer,), (traced,) = named(spans, "outer"), named(spans, "stream")
    steps = named(spans, "step")
    assert result == Ok(FrozenList((0, 2, 4)))
    assert {step.parent_id for step in steps} == {traced.span_id}
    assert len(steps) == 3
    assert traced.parent_id == outer.span_id
    assert len({span.trace_id for span in spans}) == 1
    assert traced.ending == Succeeded()
    assert FrozenList(span.name for span in spans) == (
        FrozenList(("step", "step", "step", "stream", "outer"))
    )
    assert (
        outer.started_ns
        <= traced.started_ns
        <= min(step.started_ns for step in steps)
    )


def test_traced_is_exported_once_with_success_at_an_early_stop() -> None:
    flow = (streamed(range(3)) >> step_doubled).traced("stream")
    result, spans = recorded(flow.taken(1).collected())
    (traced,), (outer,) = named(spans, "stream"), named(spans, "outer")
    assert result == Ok(FrozenList((0,)))
    assert traced.ending == Succeeded()
    assert "error.type" not in traced.attributes
    assert traced.ended_ns <= outer.ended_ns


def test_traced_ends_with_the_failure_of_the_stream() -> None:
    journal: Journal = Queue()
    result, spans = recorded(
        (lines(journal, 10) >> parsed).traced("stream").collected()
    )
    (traced,) = named(spans, "stream")
    assert result == Err("five")
    assert traced.ending == Failed(error_type="str")
    assert traced.attributes.get("error.type") == "str"


def test_traced_ends_with_a_defect_when_the_stream_crashes() -> None:
    spans: Spans = Queue()
    flow = Tracer.provides(partial(queued, spans=spans)).provide(
        crashing().traced("stream").collected()
    )
    with pytest.raises(BrokenError):
        _ = run(flow)
    (traced,) = named(FrozenList((spans.get_nowait(),)), "stream")
    assert traced.ending == Defect(exception=BrokenError(reason="crashed"))


@effect
async def pulled_by_hand() -> Result[None, Never]:
    pulled = (streamed(range(3)) >> step_doubled).traced("stream").pulled()
    _ = await annotated({"before": True})
    _ = await anext(pulled)
    _ = await annotated({"between.1": True})
    _ = await anext(pulled)
    _ = await annotated({"between.2": True})
    _ = await doubled(0).traced("consumer")
    await pulled.aclose()
    return await annotated({"after": True})


def test_traced_leaves_the_consumer_outside_the_span_between_pulls() -> None:
    _, spans = recorded(scoped(pulled_by_hand()))
    (outer,), (traced,) = named(spans, "outer"), named(spans, "stream")
    (consumer,) = named(spans, "consumer")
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
    _, spans = recorded(flow.taken(1).collected())
    (traced,), (cleaned,) = named(spans, "stream"), named(spans, "cleanup")
    assert cleaned.parent_id == traced.span_id


def test_steps_after_traced_are_outside_its_span() -> None:
    flow = streamed(range(2)).traced("stream") >> step_doubled
    _, spans = recorded(flow.collected())
    (outer,) = named(spans, "outer")
    assert {step.parent_id for step in named(spans, "step")} == {outer.span_id}


def test_race_runs_both_sides_inside_the_span() -> None:
    left = streamed(range(2)) >> step_doubled
    flow = (left.interleave_with(streamed(range(2, 4)) >> step_doubled)).traced(
        "stream"
    )
    _, spans = recorded(flow.collected())
    (traced,) = named(spans, "stream")
    steps = named(spans, "step")
    assert len(steps) == 4
    assert {step.parent_id for step in steps} == {traced.span_id}


def test_a_traced_race_stopped_early_is_exported_once_with_success() -> None:
    left = streamed(range(50)) >> step_doubled
    flow = (
        left.interleave_with(streamed(range(50, 100)) >> step_doubled)
    ).traced("stream")
    result, spans = recorded(flow.taken(2).collected())
    (traced,) = named(spans, "stream")
    assert len(result.merged().value) == 2
    assert traced.ending == Succeeded()


def test_traced_ends_cancelled_when_its_consumer_is_cancelled() -> None:
    journal: Journal = Queue()
    spans: Spans = Queue()
    flow = ticks(journal, "t", every=10, total=2).traced("stream").collected()
    limited = (
        Tracer
        .provides(partial(queued, spans=spans))
        .provide(flow)
        .limited(seconds=1)
    )
    assert run(limited, clock=TestClock()) == Err(TimedOut(seconds=1))
    (traced,) = named(FrozenList((spans.get_nowait(),)), "stream")
    assert traced.attributes.get("std.cancelled") is True


type FileLines = Stream[str, OSError]


def test_file_lines_joins_lines_that_span_blocks(tmp_path: Path) -> None:
    path = tmp_path / "lines.txt"
    _ = path.write_text("first line\n\nsecond\nlast", encoding="utf-8")
    flow = file_lines(path, block_size=4)
    _ = assert_type(flow, FileLines)
    assert run(flow.collected()) == Ok(
        FrozenList(("first line", "", "second", "last"))
    )


def test_file_lines_of_an_empty_file_is_empty(tmp_path: Path) -> None:
    path = tmp_path / "empty.txt"
    _ = path.write_text("", encoding="utf-8")
    assert run(file_lines(path).collected()) == Ok(FrozenList())


def test_file_lines_of_a_missing_file_fails_with_os_error(
    tmp_path: Path,
) -> None:
    match run(file_lines(tmp_path / "missing.txt").collected()):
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


def _held(path: Path) -> Effect[bool]:
    return threaded(partial(_held_open, path))


def _held_while_reading(path: Path, _: str) -> Effect[bool]:
    return _held(path)


def test_file_lines_closes_the_file_when_stopped_early(tmp_path: Path) -> None:
    path = tmp_path / "lines.txt"
    _ = path.write_text("one\ntwo\nthree\n", encoding="utf-8")
    first = file_lines(path, block_size=2).taken(1)
    flow = (first >> partial(_held_while_reading, path)) + _held(path)
    assert run(flow.collected()) == Ok(FrozenList((True, False)))
