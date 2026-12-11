from typing import Never, assert_never, assert_type, final

import pytest

from std.collections import FrozenList, FrozenOrderedSet
from std.result import Err, Ok, Partition, Result, collected, partitioned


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


def test_a_step_changes_a_value_and_keeps_a_failure() -> None:
    assert (halved(8) >> str, halved(3) >> str) == (
        Ok(value="4"),
        Err(error="3 is odd"),
    )


def test_a_step_takes_the_next_result_from_a_value() -> None:
    assert (halved(8) >> halved, halved(6) >> halved) == (
        Ok(value=2),
        Err(error="3 is odd"),
    )


def test_a_step_keeps_the_first_failure() -> None:
    assert halved(5) >> halved >> str == Err(error="5 is odd")


def length(reason: str) -> Result[int, str]:
    return halved(len(reason))


def test_a_handler_recovers_a_failure_and_keeps_a_value() -> None:
    assert (halved(3) | length, halved(11) | length, halved(8) | length) == (
        Ok(value=4),
        Err(error="9 is odd"),
        Ok(value=4),
    )


def test_a_handler_may_return_a_plain_value() -> None:
    measured: Result[int, Never] = halved(3) | len
    assert measured == Ok(value=8)


def test_partitioned_splits_values_from_errors_in_order() -> None:
    assert partitioned(map(halved, (2, 3, 8, 5))) == Partition(
        values=FrozenList((1, 4)), errors=FrozenList(("3 is odd", "5 is odd"))
    )


def small(number: int) -> Result[int, int]:
    if number > 2:
        return Err(error=number)
    return Ok(value=number)


def test_a_step_joins_the_failures_of_both_results() -> None:
    joined: Result[int, int] | Err[str] = halved(8) >> small
    assert (joined, halved(4) >> small, halved(3) >> small) == (
        Err(error=4),
        Ok(value=2),
        Err(error="3 is odd"),
    )


def test_a_trailing_handler_recovers_the_whole_chain() -> None:
    whole: Result[int, Never] = halved(12) >> halved >> halved | len
    assert whole == Ok(value=8)


@final
class TextLength:
    def __call__(self, text: str) -> int:
        return len(text)

    def __rrshift__(self, _: object) -> TextLength:
        return self

    def __ror__(self, _: object) -> TextLength:
        return self


def test_a_step_must_take_the_value_before_it() -> None:
    fits: Result[int, str] = halved(4) >> str >> TextLength()
    with pytest.raises(TypeError, match="len"):
        _ = assert_type(Ok(value=4) >> TextLength(), TextLength)
    assert fits == Ok(value=1)


def test_a_handler_must_take_the_failure_it_handles() -> None:
    fits: Result[int, Never] = halved(3) | TextLength()
    with pytest.raises(TypeError, match="len"):
        _ = assert_type(Err(error=3) | TextLength(), TextLength)
    assert fits == Ok(value=8)


def test_a_result_fits_where_a_wider_one_is_expected() -> None:
    wider: Result[int | None, str | int] = halved(4)
    assert wider == Ok(value=2)


def test_equal_results_are_equal_and_hash_alike() -> None:
    found = FrozenOrderedSet((
        Ok(value=1),
        Ok(value=1),
        Err(error=1),
        Err(error=1),
        Ok(value=2),
    ))
    assert FrozenList(found) == FrozenList((
        Ok(value=1),
        Err(error=1),
        Ok(value=2),
    ))


def test_a_value_differs_from_an_error_that_holds_the_same() -> None:
    assert (Ok(value=1) != Err(error=1), Err(error=1) != Ok(value=1)) == (
        True,
        True,
    )


def test_a_result_shows_what_it_holds() -> None:
    assert (repr(Ok(value="a")), repr(Err(error=2))) == (
        "Ok(value='a')",
        "Err(error=2)",
    )


def checked(number: int) -> Result[int, str | int]:
    return halved(number) >> small


type CheckedOrText = Ok[int] | Ok[str] | Err[str]
type CheckedOrSize = Ok[int] | Err[int]


def test_on_recovers_one_failure_and_keeps_the_others() -> None:
    caught_size = checked(8).on(int) | str
    caught_reason = checked(3).on(str) | len
    _ = assert_type(caught_size, CheckedOrText)
    _ = assert_type(caught_reason, CheckedOrSize)
    assert (
        caught_size,
        checked(3).on(int) | str,
        caught_reason,
        checked(8).on(str) | len,
        checked(4).on(int) | str,
    ) == (
        Ok(value="4"),
        Err(error="3 is odd"),
        Ok(value=8),
        Err(error=4),
        Ok(value=2),
    )


type NeverFailing = Ok[int] | Err[Never]


def test_on_the_only_failure_leaves_none() -> None:
    measured = halved(3).on(str) | len
    _ = assert_type(measured, NeverFailing)
    assert (measured, halved(8).on(str) | len) == (Ok(value=8), Ok(value=4))


def test_on_needs_a_handler_of_the_caught_failure() -> None:
    with pytest.raises(TypeError, match="len"):
        _ = assert_type(Err(error=3).on(int) | TextLength(), TextLength)


type HalfOrReason = Ok[int] | Ok[str]


def test_merged_gives_the_value_or_the_error_as_a_value() -> None:
    merged = halved(3).merged()
    _ = assert_type(merged, HalfOrReason)
    wider: Ok[int | str] = merged
    assert (wider, halved(8).merged()) == (Ok(value="3 is odd"), Ok(value=4))


type BothHalved = Ok[tuple[int, int]] | Err[str] | Err[int]


def test_and_pairs_two_values() -> None:
    both = halved(8) & small(2)
    _ = assert_type(both, BothHalved)
    assert both == Ok(value=(4, 2))


def test_and_gives_the_first_failure_left_first() -> None:
    assert (
        halved(3) & small(4),
        halved(8) & small(4),
        halved(5) & small(1),
    ) == (Err(error="3 is odd"), Err(error=4), Err(error="5 is odd"))


type Paired = Ok[tuple[int, str]]
type FailedPair = Err[str]


def test_and_of_known_outcomes_keeps_their_kinds() -> None:
    paired = Ok(value=1) & Ok(value="a")
    failed = Ok(value=1) & Err(error="b")
    _ = assert_type(paired, Paired)
    _ = assert_type(failed, FailedPair)
    assert (paired, failed) == (Ok(value=(1, "a")), Err(error="b"))


def test_failing_as_converts_the_error_and_keeps_a_value() -> None:
    sized_reason: Result[int, int] = halved(3).failing_as(len)
    assert (sized_reason, halved(8).failing_as(len)) == (
        Err(error=8),
        Ok(value=4),
    )


def test_on_success_runs_a_step_on_a_value_and_keeps_the_value() -> None:
    watched: Result[int, str | int] = halved(8).on_success(small)
    assert (
        halved(4).on_success(halved),
        watched,
        halved(3).on_success(small),
        halved(4).on_success(str),
    ) == (Ok(value=2), Err(error=4), Err(error="3 is odd"), Ok(value=2))


def test_on_failure_runs_a_step_on_an_error_and_keeps_it() -> None:
    watched: Result[int, int | str] = small(4).on_failure(halved)
    assert (
        watched,
        small(3).on_failure(halved),
        small(2).on_failure(halved),
        small(4).on_failure(str),
    ) == (Err(error=4), Err(error="3 is odd"), Ok(value=2), Err(error=4))
