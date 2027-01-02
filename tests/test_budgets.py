from collections.abc import Callable, Iterator
from functools import partial
from itertools import count
from operator import contains
from sys import setprofile
from types import FrameType
from typing import Final, Literal, final

from std.codec import Json, Tags, validated
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.record import record
from std.result import Ok, Result
from std.schema import Malformed
lazy from std.collections import OrderedSet


@final
@record
class Span:
    start: int
    end: int


@final
@record
class Symbol:
    path: str
    name: str
    span: Span


@final
@record
class Reading:
    kind: Literal["read", "call"]
    symbol: Symbol
    targets: FrozenList[Symbol]


def symbol(line: int) -> Symbol:
    return Symbol(
        path=f"src/module{line}.py",
        name="total",
        span=Span(start=line, end=line + 9),
    )


targets: Final = map(symbol, range(2, 6))
READING: Final = Reading(
    kind="read",
    symbol=symbol(1),
    targets=FrozenList.of(targets),
)
DECODE_CALLS: Final = 40
VALIDATE_CALLS: Final = 200
RENDER_CALLS: Final = 450
HASH_CALLS: Final = 4
DOCUMENT: Final = Json(Reading)


def _tally(
    counted: Iterator[int],
    _frame: FrameType,
    event: str,
    _argument: object,
) -> None:
    if event in {"call", "c_call"}:
        _ = next(counted)


def calls(work: Callable[[], object]) -> int:
    counted = count()
    setprofile(partial(_tally, counted))
    try:
        _ = work()
    finally:
        setprofile(None)
    return next(counted)


def text(found: Result[str, Malformed], /) -> str:
    match found:
        case Ok(written):
            return written
        case _:
            raise AssertionError(found.error.message)


def reading(targets: int) -> Reading:
    found = map(symbol, range(targets))
    return Reading(kind="read", symbol=symbol(1), targets=FrozenList.of(found))


def test_decoding_json_text_makes_no_call_for_each_record() -> None:
    small = DOCUMENT.render(reading(4))
    few = text(small)
    large = DOCUMENT.render(reading(40))
    many = text(large)
    assert DOCUMENT.parse(many) == Ok(reading(40))
    assert calls(partial(DOCUMENT.parse, few)) == calls(
        partial(DOCUMENT.parse, many)
    )


def test_decoding_a_document_stays_within_its_calls() -> None:
    tagged = text(DOCUMENT.render(READING))
    assert DOCUMENT.parse(tagged) == Ok(READING)
    assert calls(partial(DOCUMENT.parse, tagged)) <= DECODE_CALLS


def test_validating_a_parsed_value_stays_within_its_calls() -> None:
    plain = text(Json(Reading, tags=Tags.OMITTED).render(READING))
    parsed = Json.parse(plain)
    assert isinstance(parsed, Ok)
    assert validated(parsed.value, Reading) == Ok(READING)
    assert calls(partial(validated, parsed.value, Reading)) <= VALIDATE_CALLS


def test_rendering_a_document_stays_within_its_calls() -> None:
    assert calls(partial(DOCUMENT.render, READING)) <= RENDER_CALLS


def test_a_record_that_was_hashed_hashes_again_within_its_calls() -> None:
    assert hash(READING) == hash(READING)
    assert calls(partial(hash, READING)) <= HASH_CALLS


def names(size: int) -> OrderedSet[str]:
    return FrozenOrderedSet.of(f"name{index}" for index in range(size))


def lengths(size: int) -> Iterator[tuple[str, int]]:
    return ((name, len(name)) for name in names(size))


def set_calls(size: int) -> int:
    left, right = names(size), names(size)

    def work() -> None:
        assert left == right
        assert left <= right
        assert left & right
        assert left | right
        assert not left - right
        assert not left.isdisjoint(right)
        assert hash(left) == hash(right)

    return calls(work)


def mapping_calls(size: int) -> int:
    left = FrozenOrderedDict.of_pairs(lengths(size))
    right = FrozenOrderedDict.of_pairs(lengths(size))

    def work() -> None:
        assert left == right
        assert left | right
        assert FrozenList.of(left.items())
        assert FrozenList.of(left.values())
        assert hash(left) == hash(right)

    return calls(work)


def test_a_set_operation_makes_no_call_for_each_item() -> None:
    assert set_calls(4) == set_calls(40)


def test_a_mapping_operation_makes_no_call_for_each_entry() -> None:
    assert mapping_calls(4) == mapping_calls(40)


def test_a_missing_key_costs_no_more_calls_than_a_present_one() -> None:
    found = FrozenOrderedDict.of_pairs(lengths(4))
    assert calls(partial(found.get, "absent")) == calls(
        partial(found.get, "name1")
    )
    assert calls(partial(contains, found, "absent")) == calls(
        partial(contains, found, "name1")
    )


def test_freezing_a_frozen_mapping_returns_it() -> None:
    found = FrozenOrderedDict.of_pairs(lengths(4))
    assert FrozenOrderedDict.of(found) is found
