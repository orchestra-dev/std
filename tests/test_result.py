from typing import assert_never

from std.collections import FrozenList
from std.result import (
    Err,
    Ok,
    Partition,
    Result,
    chained,
    collected,
    mapped,
    partitioned,
    recovered,
)


def halved(number: int) -> Result[int, str]:
    if number % 2:
        return Err(error=f"{number} is odd")
    return Ok(value=number // 2)


def described(result: Result[int, str]) -> str:
    match result:
        case Ok(value=value):
            return f"half is {value}"
        case Err(error=reason):
            return reason
        case _:
            assert_never(result)


def test_a_result_matches_its_value_or_its_error() -> None:
    assert (described(halved(4)), described(halved(3))) == (
        "half is 2",
        "3 is odd",
    )


def test_collected_holds_every_value_in_order() -> None:
    assert collected(map(halved, (2, 8, 4))) == Ok(value=FrozenList((1, 4, 2)))


def test_collected_stops_at_the_first_failure() -> None:
    numbers = iter((2, 3, 5, 4))
    assert collected(map(halved, numbers)) == Err(error="3 is odd")
    assert FrozenList(numbers) == (5, 4)


def test_collected_of_nothing_is_empty() -> None:
    assert collected(()) == Ok(value=FrozenList())


def test_mapped_changes_a_value_and_keeps_a_failure() -> None:
    assert (mapped(halved(8), change=str), mapped(halved(3), change=str)) == (
        Ok(value="4"),
        Err(error="3 is odd"),
    )


def test_chained_takes_the_next_step_from_a_value() -> None:
    assert (
        chained(halved(8), step=halved),
        chained(halved(6), step=halved),
    ) == (Ok(value=2), Err(error="3 is odd"))


def test_chained_keeps_the_first_failure() -> None:
    assert chained(halved(5), step=halved) == Err(error="5 is odd")


def length(reason: str) -> Result[int, str]:
    return halved(len(reason))


def test_recovered_handles_a_failure_and_keeps_a_value() -> None:
    assert (
        recovered(halved(3), handle=length),
        recovered(halved(11), handle=length),
        recovered(halved(8), handle=length),
    ) == (Ok(value=4), Err(error="9 is odd"), Ok(value=4))


def test_partitioned_splits_values_from_errors_in_order() -> None:
    assert partitioned(map(halved, (2, 3, 8, 5))) == Partition(
        values=FrozenList((1, 4)), errors=FrozenList(("3 is odd", "5 is odd"))
    )
