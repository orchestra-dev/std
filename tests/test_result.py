from functools import partial
from queue import Queue
from typing import Final, Never, assert_never, assert_type, final

import pytest

from std.collections import FrozenList, FrozenOrderedSet
from std.record import error, record
from std.result import (
    Defect,
    Err,
    FailureError,
    Ok,
    Partition,
    Result,
    ResumedError,
    Steps,
    catching,
    collected,
    do,
    each,
    failing,
    outcome,
    partitioned,
    raised,
    refused,
    scoped,
)


def halved(number: int) -> Result[int, str]:
    if number % 2:
        return Err(f"{number} is odd")
    return Ok(number // 2)


def described(result: Result[int, str]) -> str:
    match result:
        case Ok(value):
            return f"half is {value}"
        case Err(reason):
            return reason
        case _:
            assert_never(result)


def test_a_result_matches_its_value_or_its_error() -> None:
    assert (described(halved(4)), described(halved(3))) == (
        "half is 2",
        "3 is odd",
    )


def test_collected_holds_every_value_in_order() -> None:
    assert collected(map(halved, (2, 8, 4))) == Ok(FrozenList((1, 4, 2)))


def test_collected_stops_at_the_first_failure() -> None:
    numbers = iter((2, 3, 5, 4))
    assert collected(map(halved, numbers)) == Err("3 is odd")
    assert FrozenList(numbers) == (5, 4)


def test_collected_of_nothing_is_empty() -> None:
    assert collected(()) == Ok(FrozenList())


def test_each_runs_a_step_on_every_value_in_order() -> None:
    assert each(halved)((2, 8, 4)) == Ok(FrozenList((1, 4, 2)))


def test_each_stops_at_the_first_failure() -> None:
    numbers = iter((2, 3, 5, 4))
    assert each(halved)(numbers) == Err("3 is odd")
    assert FrozenList(numbers) == (5, 4)


def test_a_step_changes_a_value_and_keeps_a_failure() -> None:
    assert (halved(8) >> str, halved(3) >> str) == (Ok("4"), Err("3 is odd"))


def test_a_step_takes_the_next_result_from_a_value() -> None:
    assert (halved(8) >> halved, halved(6) >> halved) == (
        Ok(2),
        Err("3 is odd"),
    )


def test_a_step_keeps_the_first_failure() -> None:
    assert halved(5) >> halved >> str == Err("5 is odd")


def length(reason: str) -> Result[int, str]:
    return halved(len(reason))


def test_a_handler_recovers_a_failure_and_keeps_a_value() -> None:
    assert (halved(3) | length, halved(11) | length, halved(8) | length) == (
        Ok(4),
        Err("9 is odd"),
        Ok(4),
    )


def test_a_handler_may_return_a_plain_value() -> None:
    measured: Result[int, Never] = halved(3) | len
    assert measured == Ok(8)


type Fallback = Result[int, Never]
type Replaced = Result[str, str]


def test_a_result_is_a_step_or_a_handler() -> None:
    fallback = halved(3) | Ok(0)
    replaced = halved(8) >> Ok("done")
    _ = assert_type(fallback, Fallback)
    _ = assert_type(replaced, Replaced)
    assert (
        fallback,
        replaced,
        halved(8) | Ok(0),
        halved(3) >> Ok("done"),
        halved(3) | Err(1),
    ) == (Ok(0), Ok("done"), Ok(4), Err("3 is odd"), Err(1))


def test_partitioned_splits_values_from_errors_in_order() -> None:
    assert partitioned(map(halved, (2, 3, 8, 5))) == Partition(
        values=FrozenList((1, 4)), errors=FrozenList(("3 is odd", "5 is odd"))
    )


def small(number: int) -> Result[int, int]:
    if number > 2:
        return Err(number)
    return Ok(number)


def test_a_step_joins_the_failures_of_both_results() -> None:
    joined: Result[int, str | int] = halved(8) >> small
    assert (joined, halved(4) >> small, halved(3) >> small) == (
        Err(4),
        Ok(2),
        Err("3 is odd"),
    )


def test_a_trailing_handler_recovers_the_whole_chain() -> None:
    whole: Result[int, Never] = halved(12) >> halved >> halved | len
    assert whole == Ok(8)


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
        _ = assert_type(Ok(4) >> TextLength(), TextLength)
    assert fits == Ok(1)


def test_a_handler_must_take_the_failure_it_handles() -> None:
    fits: Result[int, Never] = halved(3) | TextLength()
    with pytest.raises(TypeError, match="len"):
        _ = assert_type(Err(3) | TextLength(), TextLength)
    assert fits == Ok(8)


def test_a_result_fits_where_a_wider_one_is_expected() -> None:
    wider: Result[int | None, str | int] = halved(4)
    assert wider == Ok(2)


def test_equal_results_are_equal_and_hash_alike() -> None:
    found = FrozenOrderedSet((Ok(1), Ok(1), Err(1), Err(1), Ok(2)))
    assert FrozenList(found) == FrozenList((Ok(1), Err(1), Ok(2)))


def test_a_value_differs_from_an_error_that_holds_the_same() -> None:
    assert (Ok(1) != Err(1), Err(1) != Ok(1)) == (True, True)


def test_an_err_resumed_by_hand_raises_resumed_error() -> None:
    taken = iter(Err("lost"))
    assert next(taken) == Err("lost")
    with pytest.raises(ResumedError) as raised:
        _ = next(taken)
    assert raised.value.error == "lost"


def test_a_result_shows_what_it_holds() -> None:
    assert (repr(Ok("a")), repr(Err(2))) == ("Ok('a')", "Err(2)")


def checked(number: int) -> Result[int, str | int]:
    return halved(number) >> small


type CheckedOrText = Result[int | str, str]
type CheckedOrSize = Result[int, int]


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
    ) == (Ok("4"), Err("3 is odd"), Ok(8), Err(4), Ok(2))


type NeverFailing = Result[int, Never]


def test_on_the_only_failure_leaves_none() -> None:
    measured = halved(3).on(str) | len
    _ = assert_type(measured, NeverFailing)
    assert (measured, halved(8).on(str) | len) == (Ok(8), Ok(4))


def test_on_recovers_with_a_result() -> None:
    caught = checked(3).on(str) | Ok(0)
    _ = assert_type(caught, CheckedOrSize)
    assert (caught, checked(8).on(str) | Ok(0)) == (Ok(0), Err(4))


def test_on_needs_a_handler_of_the_caught_failure() -> None:
    with pytest.raises(TypeError, match="len"):
        _ = assert_type(Err(3).on(int) | TextLength(), TextLength)


type HalfOrReason = Ok[int | str]


def test_merged_gives_the_value_or_the_error_as_a_value() -> None:
    merged = halved(3).merged()
    _ = assert_type(merged, HalfOrReason)
    assert (merged, halved(8).merged()) == (Ok("3 is odd"), Ok(4))


type BothHalved = Result[tuple[int, int], str | int]


def test_and_pairs_two_values() -> None:
    both = halved(8) & small(2)
    _ = assert_type(both, BothHalved)
    assert both == Ok((4, 2))


def test_and_gives_the_first_failure_left_first() -> None:
    assert (
        halved(3) & small(4),
        halved(8) & small(4),
        halved(5) & small(1),
    ) == (Err("3 is odd"), Err(4), Err("5 is odd"))


type Paired = Result[tuple[int, str], Never]
type FailedPair = Result[tuple[int, Never], str]


def test_and_of_known_outcomes_is_a_result() -> None:
    paired = Ok(1) & Ok("a")
    failed = Ok(1) & Err("b")
    _ = assert_type(paired, Paired)
    _ = assert_type(failed, FailedPair)
    assert (paired, failed) == (Ok((1, "a")), Err("b"))


def total(pair: tuple[int, int]) -> int:
    left, right = pair
    return left + right


def doubled(number: int) -> int:
    return number * 2


def test_a_step_binds_tighter_than_and() -> None:
    assert ((Ok(1) & Ok(2)) >> total, Ok(1) & Ok(2) >> doubled) == (
        Ok(3),
        Ok((1, 4)),
    )


def test_failing_as_converts_the_error_and_keeps_a_value() -> None:
    sized_reason: Result[int, int] = halved(3).failing_as(len)
    assert (sized_reason, halved(8).failing_as(len)) == (Err(8), Ok(4))


def test_on_success_runs_a_step_on_a_value_and_keeps_the_value() -> None:
    watched: Result[int, str | int] = halved(8).on_success(small)
    assert (
        halved(4).on_success(halved),
        watched,
        halved(3).on_success(small),
    ) == (Ok(2), Err(4), Err("3 is odd"))


def test_on_failure_runs_a_step_on_an_error_and_keeps_it() -> None:
    watched: Result[int, int | str] = small(4).on_failure(halved)
    assert (
        watched,
        small(3).on_failure(halved),
        small(2).on_failure(halved),
    ) == (Err(4), Err("3 is odd"), Ok(2))


@final
@record
class Odd:
    number: int


@failing(Odd)
def halving(number: int) -> int | Odd:
    if number % 2:
        return Odd(number=number)
    return number // 2


@failing(Odd)
def digits(number: int) -> list[str] | Odd:
    if number % 2:
        return Odd(number=number)
    return list(str(number))


type HalvingOrOdd = Result[int, Odd]
type DigitsOrOdd = Result[list[str], Odd]


def test_failing_makes_a_failure_an_err_and_anything_else_ok() -> None:
    halved_even = halving(8)
    halved_odd = halving(3)
    _ = assert_type(halved_even, HalvingOrOdd)
    _ = assert_type(halved_odd, HalvingOrOdd)
    assert (halved_even, halved_odd) == (Ok(4), Err(Odd(number=3)))


def test_failing_takes_its_value_type_from_the_rest_of_the_return() -> None:
    split = digits(12)
    _ = assert_type(split, DigitsOrOdd)
    assert split == Ok(["1", "2"])


def test_failing_keeps_the_name_of_the_function() -> None:
    assert halving.__name__ == "halving"


@final
@record
class Unknown:
    name: str


TOOLS: Final = {"uv": 3}

type VersionOrUnknown = Result[int, Unknown]


def test_outcome_makes_none_the_given_failure_and_anything_else_ok() -> None:
    known = outcome(TOOLS.get("uv"), otherwise=Unknown(name="uv"))
    missing = outcome(TOOLS.get("pip"), otherwise=Unknown(name="pip"))
    _ = assert_type(known, VersionOrUnknown)
    assert (known, missing) == (Ok(3), Err(Unknown(name="pip")))


def test_outcome_with_a_failure_steps_after_a_result() -> None:
    located = partial(outcome, otherwise=Unknown(name="pip"))
    assert (Ok(TOOLS.get("uv")) >> located, Ok(None) >> located) == (
        Ok(3),
        Err(Unknown(name="pip")),
    )


type HalvedOrSmall = Result[int, str | int]


def test_xor_gives_the_first_success_else_the_left_failure() -> None:
    raced = halved(3) ^ small(2)
    _ = assert_type(raced, HalvedOrSmall)
    assert (raced, halved(8) ^ small(2), halved(3) ^ small(4)) == (
        Ok(2),
        Ok(4),
        Err("3 is odd"),
    )


type ParsedNumber = Result[int, ValueError]


@catching(ValueError)
def port_of(text: str) -> int:
    return int(text)


def test_catching_holds_the_listed_exception_as_a_failure() -> None:
    parsed = port_of("x")
    _ = assert_type(parsed, ParsedNumber)
    match parsed:
        case Err(ValueError() as failure):
            assert "'x'" in str(failure)
        case _:
            pytest.fail(f"expected a ValueError, got {parsed!r}")


def test_catching_succeeds_with_what_the_function_returns() -> None:
    assert port_of("80") == Ok(80)


def test_catching_holds_a_subclass_of_a_listed_exception() -> None:
    assert catching(OSError)(opened)("").failing_as(type) == Err(
        FileNotFoundError
    )


def opened(name: str) -> str:
    if not name:
        raise FileNotFoundError(name)
    if name != "lane":
        raise KeyError(name)
    return "done"


type OpenedOrMissing = Result[str, OSError | KeyError]


def test_catching_several_kinds_fails_as_their_union() -> None:
    found = catching(OSError, KeyError)(opened)
    _ = assert_type(found("lane"), OpenedOrMissing)
    assert (
        found("lane"),
        found("land").failing_as(type),
        found("").failing_as(type),
    ) == (Ok("done"), Err(KeyError), Err(FileNotFoundError))


def test_catching_lets_an_unlisted_exception_through() -> None:
    with pytest.raises(ValueError, match="'x'"):
        _ = catching(KeyError)(int)("x")


type HalvedOrParsed = Result[int, str | ValueError]


def test_catching_keeps_a_failure_the_function_returns() -> None:
    caught_half = catching(ValueError)(halved)
    _ = assert_type(caught_half(3), HalvedOrParsed)
    assert (caught_half(3), caught_half(8)) == (Err("3 is odd"), Ok(4))


@final
@record
class Bad:
    text: str


@final
@record
class TooBig:
    total: int


def parsed(text: str) -> Result[int, Bad]:
    return Ok(int(text)) if text.isdigit() else Err(Bad(text=text))


def bounded(total: int) -> Result[int, TooBig]:
    return Ok(total) if total < 100 else Err(TooBig(total=total))


type Journal = Queue[str]

type Summed = Result[int, Bad | TooBig]


def read(journal: Journal) -> FrozenList[str]:
    return FrozenList(journal.get_nowait() for _ in range(journal.qsize()))


@do
def summed(left: str, right: str, journal: Journal) -> Steps[int, Bad | TooBig]:
    first = yield from parsed(left)
    journal.put_nowait("first")
    second = yield from parsed(right)
    journal.put_nowait("second")
    return (yield from bounded(first + second))


def test_do_chains_result_steps_to_the_returned_value() -> None:
    assert assert_type(summed("2", "3", Queue()), Summed) == Ok(5)


def test_do_stops_at_the_first_failure() -> None:
    journal: Journal = Queue()
    failed = summed("2", "x", journal)
    assert (failed, read(journal)) == (
        Err(Bad(text="x")),
        FrozenList(("first",)),
    )


def test_do_closes_the_steps_at_a_failure() -> None:
    journal: Journal = Queue()

    @do
    def guarded() -> Steps[int, Bad]:
        try:
            return (yield from parsed("x"))
        finally:
            journal.put_nowait("closed")

    assert (guarded(), read(journal)) == (
        Err(Bad(text="x")),
        FrozenList(("closed",)),
    )


type Refusal = Result[None, str]


def test_refused_makes_a_found_refusal_the_failure_and_none_ok() -> None:
    bad = refused("bad")
    _ = assert_type(bad, Refusal)
    assert (refused(None), bad) == (Ok(None), Err("bad"))


def test_collected_refusals_give_the_first_or_ok() -> None:
    assert (
        collected(map(refused, [None, "bad", "worse"])),
        collected(map(refused, [None, None])),
    ) == (Err("bad"), Ok(FrozenList((None, None))))


def test_raised_gives_the_value_of_a_success() -> None:
    assert raised(Ok(1)) == 1


def test_raised_raises_a_failure_that_is_an_exception_itself() -> None:
    failure = OSError("disk gone")
    with pytest.raises(OSError, match="disk gone") as found:
        _ = raised(Err(failure))
    assert found.value is failure


def test_raised_raises_failure_error_holding_any_other_failure() -> None:
    with pytest.raises(FailureError) as found:
        _ = raised(Err(Bad(text="x")))
    assert found.value.error == Bad(text="x")


type Endings = Queue[tuple[int, Result[int, str] | Defect]]


def ended(
    endings: Endings, resource: int, /, *, ending: Result[int, str] | Defect
) -> None:
    endings.put_nowait((resource, ending))


def seen(endings: Endings) -> FrozenList[tuple[int, Result[int, str] | Defect]]:
    return FrozenList(endings.get_nowait() for _ in range(endings.qsize()))


@pytest.mark.parametrize(
    ("resource", "body"), [(4, Ok(2)), (3, Err("3 is odd"))]
)
def test_scoped_releases_the_resource_with_how_the_body_ended(
    resource: int, body: Result[int, str]
) -> None:
    endings: Endings = Queue()
    release = partial(ended, endings)
    found = scoped(Ok(resource), body=halved, release=release)
    assert (found, seen(endings)) == (body, FrozenList(((resource, body),)))


def test_scoped_returns_a_failed_acquire_without_body_or_release() -> None:
    endings: Endings = Queue()
    bodies: Endings = Queue()
    body = partial(_noted_halved, bodies)
    found = scoped(Err("none left"), body=body, release=partial(ended, endings))
    assert (found, seen(bodies), seen(endings)) == (
        Err("none left"),
        FrozenList(),
        FrozenList(),
    )


def _noted_halved(bodies: Endings, number: int) -> Result[int, str]:
    bodies.put_nowait((number, Ok(number)))
    return halved(number)


@final
@error
class CrashedError(Exception):
    number: int


def crashed(number: int) -> Result[int, str]:
    raise CrashedError(number=number)


def test_scoped_releases_with_a_defect_and_reraises_when_the_body_raises() -> (
    None
):
    endings: Endings = Queue()
    with pytest.raises(CrashedError) as raised_by:
        _ = scoped(Ok(4), body=crashed, release=partial(ended, endings))
    assert seen(endings) == FrozenList((
        (4, Defect(exception=raised_by.value)),
    ))
