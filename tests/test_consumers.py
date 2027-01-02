from asyncio import Queue, sleep
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Sequence
from functools import partial
from importlib.resources import files
from operator import add
from pathlib import Path
from sys import executable
from typing import Final, Never, assert_type

from hypothesis import given, strategies
from nodejs_wheel.executable import call_node

from std.collections import (
    FrozenList,
    FrozenOrderedSet,
    OrderedMapping,
    Relation,
)
from std.consumers import (
    Empty,
    NoMatch,
    drain,
    duplicated,
    find_where,
    fold,
    grouped,
    maximum,
    related,
    tallied,
    totalled,
)
from std.effect import Clock, Effect, Random, TimedOut, effect, settled
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import Stream, stream, streamed
from tests import test_effect
from tests.test_collections import TESTS, TYPE_CHECK_BUDGET_SECONDS

INVALID_CONSUMERS: Final = TESTS / "fixtures" / "invalid_consumers.txt"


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
type Counted = Effect[int, OSError | LookupError, Clock | Random]
type Validated = Effect[int, OSError | Empty, Clock]


def check_consumer_types(
    one: Effect[str, OSError, Clock],
    many: Stream[str, OSError, Clock],
) -> None:
    def lookup(value: int) -> Effect[int, LookupError, Random]:
        return settled(Ok(value))

    _ = assert_type(one >> parse ^ maximum(), OnePeak)
    _ = assert_type(many >> parse ^ maximum(), ManyPeak)
    _ = assert_type(many >> parse >> lookup ^ FrozenList, FullHistory)
    first_positive = find_where(positive)
    _ = assert_type(many >> parse ^ first_positive, First)
    _ = assert_type(one >> parse ^ first_positive, First)

    def report(values: Sequence[str]) -> Effect[int, LookupError, Random]:
        size = Ok(len(values))
        return settled(size)

    def optional_report(
        values: Sequence[str],
    ) -> int | Effect[int, LookupError, Random]:
        return report(values) if values else 0

    _ = assert_type((many ^ FrozenList) >> optional_report, Counted)
    _ = assert_type((one ^ FrozenList) >> optional_report, Counted)
    _ = assert_type((many ^ FrozenList) >> report, Counted)
    _ = assert_type((one ^ FrozenList) >> report, Counted)
    _ = assert_type((many ^ FrozenList) >> nonempty_count, Validated)
    _ = assert_type((one ^ FrozenList) >> nonempty_count, Validated)


def nonempty_count(values: Sequence[str]) -> Result[int, Empty]:
    return Ok(len(values)) if values else Err(Empty())


def found_error(error: OSError) -> bool:
    return bool(error.args)


def present(value: object) -> bool:
    return value is not None


type MissingFile = Effect[FileNotFoundError, NoMatch]
type Match = Effect[int, NoMatch]


def test_general_predicate_preserves_the_source_element_type() -> None:
    selected = streamed(range(1, 3)) ^ find_where(present)
    _ = assert_type(selected, Match)
    assert (selected > run).merged().value in range(1, 3)


def test_specific_predicate_preserves_a_subtype() -> None:
    error = FileNotFoundError("gone")
    found = streamed((error,)) ^ find_where(found_error)
    _ = assert_type(found, MissingFile)
    assert (found > run) == Ok(error)
    one = settled(Ok(error)) ^ find_where(found_error)
    _ = assert_type(one, MissingFile)
    assert (one > run) == Ok(error)


def test_callers() -> None:
    one = settled(Ok("1"))
    check_consumer_types(one, streamed(("1",)))
    values = streamed((3, -1, 2))
    assert (values >> doubled ^ maximum() > run) == Ok(6)
    assert (values >> doubled ^ FrozenList > run) == Ok(FrozenList(6, -2, 4))
    assert (settled(Ok(3)) >> doubled ^ maximum() > run) == Ok(6)
    assert (settled(Ok(3)) ^ FrozenList > run) == Ok(FrozenList(3))
    empty: Stream[int] = streamed(())
    assert (empty ^ maximum() > run) == Err(Empty())
    assert (empty ^ FrozenList > run) == Ok(FrozenList())
    assert (values ^ find_where(positive) > run).merged().value in range(2, 4)
    assert (streamed((-1,)) ^ find_where(positive) > run) == Err(NoMatch())
    problem = OSError("offline")
    failed: Stream[int, OSError] = streamed(Err(problem))
    assert (failed ^ maximum() > run) == Err(problem)
    assert (failed ^ find_where(positive) > run) == Err(problem)
    assert (failed ^ FrozenList > run) == Err(problem)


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

    first_positive = find_where(positive)
    alarm = readings() ^ first_positive
    assert journal.empty()
    for _ in range(2):
        assert (alarm > run) == Ok(2)
        assert test_effect.read(journal) == (-1, 2, "closed")


def test_singleton_consumers_close_before_continuing() -> None:
    journal = Queue[str]()
    source = test_effect.resource(journal, "one")

    def after(_: object) -> None:
        journal.put_nowait("next")

    for item in (source, streamed(source)):
        for reduced in (
            item ^ maximum(),
            item ^ find_where(bool),
            item ^ FrozenList,
            item ^ fold(str, step=add),
            item ^ drain(),
        ):
            assert (reduced >> after > run) == Ok(None)
            assert test_effect.read(journal) == (
                "open one",
                "close one",
                "next",
            )


def test_failed_and_cancelled_consumers_close_before_recovery() -> None:
    journal = Queue[str]()
    source = test_effect.resource(journal, "one")

    def recover(error: object) -> object:
        journal.put_nowait("recover")
        return error

    for found, expected in (
        (source ^ find_where(str.isdecimal), NoMatch()),
        (
            source >> partial(test_effect.broken, journal) ^ maximum(),
            "broken would not open",
        ),
        (
            (source >> test_effect.stalling ^ maximum()).limited(seconds=1),
            TimedOut(seconds=1),
        ),
    ):
        assert (found | recover > run(clock=TestClock())) == Ok(expected)
        assert test_effect.read(journal) == ("open one", "close one", "recover")


NUMBERS: Final = strategies.lists(strategies.integers())


@given(NUMBERS)
def test_reducers_against_python(values: Sequence[int]) -> None:
    source = streamed(tuple(values))
    assert ((source ^ FrozenList > run).value ^ tallied()) == (
        values ^ tallied()
    )
    assert (source ^ maximum() > run) == (
        Ok(max(values)) if values else Err(Empty())
    )
    matched = source ^ find_where(positive) > run
    if any(map(positive, values)):
        assert isinstance(matched, Ok)
        assert matched.value in values
        assert positive(matched.value)
    else:
        assert matched == Err(NoMatch())


def test_consumption_and_recovery_precedence() -> None:
    valid = streamed(("4", "7")) >> parse ^ maximum() | Ok(-1)
    invalid = streamed(("4", "offline")) >> parse ^ maximum() | Ok(-1)
    _ = assert_type(valid, Number)
    _ = assert_type(invalid, Number)
    assert (valid > run) == Ok(7)
    assert (invalid > run) == Ok(-1)

    empty: Stream[str] = streamed(())
    assert (empty >> parse ^ maximum() | Ok(-1) > run) == Ok(-1)


def test_custom_fold_creates_state_at_run_time() -> None:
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
    assert (job > run) == Ok("201")
    assert (job > run) == Ok("201")
    assert test_effect.read(starts) == (1, 1)


@effect
async def read_first[T, E](source: Stream[T, E]) -> Result[T, E | Empty]:
    async with source.subscribed() as items:
        return await first_item(items)


async def first_item[T, E](
    items: AsyncIterator[Result[T, E]],
    /,
) -> Result[T, E | Empty]:
    return await anext(items, Err(Empty()))


def test_custom_consumer_closes_after_one_item() -> None:
    journal = Queue[str]()

    @stream
    async def readings() -> AsyncGenerator[Result[int, Never]]:
        try:
            yield await sleep(0, Ok(7))
            journal.put_nowait("pulled a second item")
            yield await sleep(0, Ok(8))
        finally:
            journal.put_nowait("closed")

    job = read_first(readings())
    assert journal.empty()
    assert (job > run) == Ok(7)
    assert test_effect.read(journal) == ("closed",)


def test_custom_consumer_forwards_typed_failure() -> None:
    problem = OSError("offline")
    source: Stream[int, OSError] = streamed(Err(problem))
    assert (read_first(source) > run) == Err(problem)


def sorted_values(values: Iterable[int]) -> FrozenList[int]:
    return FrozenList.of(sorted(values))


SMALL_NUMBERS: Final = strategies.lists(
    strategies.integers(min_value=-4, max_value=4)
)


@given(
    SMALL_NUMBERS,
    SMALL_NUMBERS,
)
def test_union_can_manifest_an_explicit_order(
    left: Sequence[int],
    right: Sequence[int],
) -> None:
    selected = (
        streamed(tuple(left)) + streamed(tuple(right)) >> doubled ^ FrozenList
    ) >> sorted_values
    expected = sorted(map(doubled, (*left, *right)))
    assert (selected > run) == Ok(FrozenList.of(expected))


def test_effect_manifests_one_value() -> None:
    assert ((settled(Ok(4)) ^ FrozenList) >> sorted_values > run) == Ok(
        FrozenList(4)
    )


def test_empty_collection_is_delivered_and_its_failure_can_be_recovered() -> (
    None
):
    source: Stream[str] = streamed(())
    recovered = (source ^ FrozenList) >> nonempty_count | Ok(-1)
    _ = assert_type(recovered, Number)
    assert (recovered > run) == Ok(-1)


def test_failed_source_skips_processing_the_collection() -> None:
    def unexpected(_: Sequence[str]) -> int:
        raise AssertionError

    assert ((streamed(Err("stopped")) ^ FrozenList) >> unexpected > run) == Err(
        "stopped"
    )


def test_invalid_consumers_are_rejected(tmp_path: Path) -> None:
    module = tmp_path / "invalid_consumers.py"
    _ = module.write_text(INVALID_CONSUMERS.read_text())
    checked = call_node(
        str(files("basedpyright") / "index.js"),
        "--pythonpath",
        executable,
        str(module),
        return_completed_process=True,
        cwd=TESTS.parent,
        timeout=TYPE_CHECK_BUDGET_SECONDS,
        capture_output=True,
        text=True,
    )
    assert isinstance(checked.stdout, str)
    assert checked.stdout.count('error: Operator "^" not supported') == 4
    assert 'in function "value"' in checked.stdout


def keyed(value: int) -> tuple[int, int]:
    return (value % 3, value)


@given(NUMBERS)
def test_pairs_reduce_to_a_relation_at_once_or_when_run(
    values: Sequence[int],
) -> None:
    pairs = FrozenList.of(keyed(value) for value in values)
    expected = Relation.of(pairs)
    assert (
        pairs ^ related(),
        FrozenOrderedSet.of(pairs) ^ related(),
        iter(pairs) ^ related(),
        streamed(values) >> keyed ^ related() > run,
    ) == (expected, expected, expected, Ok(expected))


def size(value: int) -> int:
    return abs(value) % 3


@given(NUMBERS)
def test_a_stream_reduces_to_what_its_items_reduce_to(
    values: Sequence[int],
) -> None:
    source = streamed(values)
    assert (
        source ^ tallied() > run,
        source ^ grouped(by=size) > run,
        source ^ totalled(by=size, of=abs) > run,
        source ^ duplicated() > run,
    ) == (
        Ok(values ^ tallied()),
        Ok(values ^ grouped(by=size)),
        Ok(values ^ totalled(by=size, of=abs)),
        Ok(values ^ duplicated()),
    )


def tally_of(values: Iterable[int]) -> OrderedMapping[int, int]:
    return values ^ tallied()


def test_any_iterable_reduces_at_once() -> None:
    assert tally_of(value for value in (1, 1, 2)) == {1: 2, 2: 1}


def test_an_effect_reduces_the_value_it_gives() -> None:
    assert (settled(Ok(3)) ^ grouped(by=size) > run) == Ok({0: FrozenList(3)})
