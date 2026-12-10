from typing import assert_never

from standards_runtime.collections import FrozenList
from standards_runtime.results import Err, Ok, Result, collected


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


def test_results_compare_by_kind_and_content() -> None:
    assert Ok(value=1) == Ok(value=1)
    assert Ok(value=1) != Err(error=1)


def test_collected_holds_every_value_in_order() -> None:
    assert collected(map(halved, (2, 8, 4))) == Ok(value=FrozenList((1, 4, 2)))


def test_collected_stops_at_the_first_failure() -> None:
    numbers = iter((2, 3, 5, 4))
    assert collected(map(halved, numbers)) == Err(error="3 is odd")
    assert tuple(numbers) == (5, 4)


def test_collected_of_nothing_is_empty() -> None:
    assert collected(()) == Ok(value=FrozenList())
