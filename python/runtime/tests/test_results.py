from typing import assert_never

from standards_runtime.results import Err, Ok, Result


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
