from asyncio import Queue, sleep
from collections.abc import AsyncGenerator, Sequence
from typing import Never, assert_type

from hypothesis import given, strategies

from std.collections import FrozenList
from std.consumers import Empty, NoMatch, collect, first_where, fold, maximum
from std.effect import Clock, Effect, Random, settled
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import Stream, stream, streamed
from tests import test_effect


def positive(value: int) -> bool:
    return value > 0


def doubled(value: int) -> int:
    return 2 * value


def parse(text: str) -> Result[int, ValueError]:
    try:
        return Ok(int(text))
    except ValueError as error:
        return Err(error)


type OnePeak = Effect[int, OSError | ValueError, Clock]
type ManyPeak = Effect[int, OSError | ValueError | Empty, Clock]
type FullHistory = Effect[
    FrozenList[int], OSError | ValueError | LookupError, Clock | Random
]
type First = Effect[int, OSError | ValueError | NoMatch, Clock]
type Number = Effect[int]
type Digits = Effect[str]


def check_consumer_types(
    one: Effect[str, OSError, Clock], many: Stream[str, OSError, Clock]
) -> None:
    def lookup(value: int) -> Effect[int, LookupError, Random]:
        return settled(Ok(value))

    _ = assert_type(one >> parse ^ maximum(), OnePeak)
    _ = assert_type(many >> parse ^ maximum(), ManyPeak)
    _ = assert_type(many >> parse >> lookup ^ collect(), FullHistory)
    first_positive = first_where(positive)
    _ = assert_type(many >> parse ^ first_positive, First)
    _ = assert_type(one >> parse ^ first_positive, First)


def present(value: object) -> bool:
    return value is not None


type Match = Effect[int, NoMatch]


def test_general_predicate_preserves_the_source_element_type() -> None:
    selected = streamed(range(1, 3)) ^ first_where(present)
    _ = assert_type(selected, Match)
    assert run(selected) == Ok(1)


def test_callers() -> None:
    check_consumer_types(settled(Ok("1")), streamed(("1",)))
    values = streamed((3, -1, 2))
    assert run(values >> doubled ^ maximum()) == Ok(6)
    assert run(values >> doubled ^ collect()) == Ok(FrozenList((6, -2, 4)))
    assert run(settled(Ok(3)) >> doubled ^ maximum()) == Ok(6)
    assert run(settled(Ok(3)) ^ collect()) == Ok(FrozenList((3,)))
    empty: Stream[int] = streamed(())
    assert run(empty ^ maximum()) == Err(Empty())
    assert run(empty ^ collect()) == Ok(FrozenList(()))
    assert run(values ^ first_where(positive)) == Ok(3)
    assert run(streamed((-1,)) ^ first_where(positive)) == Err(NoMatch())
    problem = OSError("offline")
    failed: Stream[int, OSError] = streamed(Err(problem))
    assert run(failed ^ maximum()) == Err(problem)
    assert run(failed ^ first_where(positive)) == Err(problem)
    assert run(failed ^ collect()) == Err(problem)


def test_early_stop_and_reuse() -> None:
    journal = Queue[int | str]()

    @stream
    async def readings() -> AsyncGenerator[Result[int, Never]]:
        try:
            for value in (-1, 2, 3):
                journal.put_nowait(value)
                yield await sleep(0, Ok(value))
        finally:
            journal.put_nowait("closed")

    first_positive = first_where(positive)
    alarm = readings() ^ first_positive
    assert journal.empty()
    for _ in range(2):
        assert run(alarm) == Ok(2)
        assert test_effect.read(journal) == (-1, 2, "closed")


@given(strategies.lists(strategies.integers()))
def test_reducers_against_python(values: Sequence[int]) -> None:
    source = streamed(tuple(values))
    assert run(source ^ collect()) == Ok(FrozenList(values))
    assert run(source ^ maximum()) == (
        Ok(max(values)) if values else Err(Empty())
    )
    expected = next((value for value in values if positive(value)), None)
    assert run(source ^ first_where(positive)) == (
        Ok(expected) if expected is not None else Err(NoMatch())
    )


def test_consumption_and_recovery_precedence() -> None:
    valid = streamed(("4", "7")) >> parse ^ maximum() | Ok(-1)
    invalid = streamed(("4", "offline")) >> parse ^ maximum() | Ok(-1)
    _ = assert_type(valid, Number)
    _ = assert_type(invalid, Number)
    assert run(valid) == Ok(7)
    assert run(invalid) == Ok(-1)

    empty: Stream[str] = streamed(())
    assert run(empty >> parse ^ maximum() | Ok(-1)) == Ok(-1)


def test_custom_fold_is_ordered_and_creates_state_at_run_time() -> None:
    starts = Queue[int]()

    def initial() -> str:
        starts.put_nowait(1)
        return ""

    def append_digit(text: str, value: int) -> str:
        return text + str(value)

    show_digits = fold(initial, step=append_digit)
    job = streamed((2, 0, 1)) ^ show_digits
    _ = assert_type(job, Digits)
    assert starts.empty()
    assert run(job) == Ok("201")
    assert run(job) == Ok("201")
    assert test_effect.read(starts) == (1, 1)
