from collections.abc import Callable, Iterator
from functools import partial
from itertools import count
from sys import setprofile
from types import FrameType
from typing import Final, Literal, final

from std.codec import Json, validated
from std.collections import FrozenList
from std.record import record
from std.result import Ok, Result
from std.schema import Malformed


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


READING: Final = Reading(
    kind="read",
    symbol=symbol(1),
    targets=FrozenList(map(symbol, range(2, 6))),
)
DECODE_CALLS: Final = 40
VALIDATE_CALLS: Final = 200
RENDER_CALLS: Final = 450
HASH_CALLS: Final = 4
DOCUMENT: Final = Json(Reading)


def _tally(
    counted: Iterator[int], _frame: FrameType, event: str, _argument: object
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
    return Reading(
        kind="read",
        symbol=symbol(1),
        targets=FrozenList(map(symbol, range(targets))),
    )


def test_decoding_json_text_makes_no_call_for_each_record() -> None:
    few = text(DOCUMENT.render(reading(4)))
    many = text(DOCUMENT.render(reading(40)))
    assert DOCUMENT.parse(many) == Ok(reading(40))
    assert calls(partial(DOCUMENT.parse, few)) == calls(
        partial(DOCUMENT.parse, many)
    )


def test_decoding_a_document_stays_within_its_calls() -> None:
    tagged = text(DOCUMENT.render(READING))
    assert DOCUMENT.parse(tagged) == Ok(READING)
    assert calls(partial(DOCUMENT.parse, tagged)) <= DECODE_CALLS


def test_validating_a_parsed_value_stays_within_its_calls() -> None:
    plain = text(Json(Reading, preserve_type=False).render(READING))
    parsed = Json.parse(plain)
    assert isinstance(parsed, Ok)
    assert validated(parsed.value, Reading) == Ok(READING)
    assert calls(partial(validated, parsed.value, Reading)) <= VALIDATE_CALLS


def test_rendering_a_document_stays_within_its_calls() -> None:
    assert calls(partial(DOCUMENT.render, READING)) <= RENDER_CALLS


def test_a_record_that_was_hashed_hashes_again_within_its_calls() -> None:
    assert hash(READING) == hash(READING)
    assert calls(partial(hash, READING)) <= HASH_CALLS
