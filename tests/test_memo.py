from collections.abc import Iterator
from functools import partial
from itertools import count, islice
from typing import Final, Never, TypeIs

from std._memo import PROBATION, WARMUP, Memo
from std._placement import may_move, step_key
from std.result import Ok
from std.stream import step

type Paired = tuple[object, int]


def paired(
    value: object,
    *,
    scale: int = 1,
    ticks: Iterator[int],
    calls: Iterator[int],
    seconds: int,
) -> Paired:
    _ = next(calls)
    _ = sum(islice(ticks, seconds))
    return value, scale


def sampling(
    calls: Iterator[int],
    *,
    seconds: int,
) -> Memo[object, ..., Paired]:
    ticks = count()
    return Memo(
        partial(paired, ticks=ticks, calls=calls, seconds=seconds),
        clock=partial(next, ticks),
    )


def warmed(calls: Iterator[int], *, seconds: int) -> Memo[object, ..., Paired]:
    memo = sampling(calls, seconds=seconds)
    for index in range(WARMUP):
        _ = memo(index % 8)
    return memo


def test_a_repeated_input_is_computed_once_while_sampling() -> None:
    calls = count()
    _ = warmed(calls, seconds=100)
    assert next(calls) == 8


def test_slow_repeated_work_keeps_its_answers() -> None:
    calls = count()
    memo = warmed(calls, seconds=100)
    assert memo(3) == (3, 1)
    assert memo(3) == (3, 1)
    assert next(calls) == 9


def test_work_cheaper_than_a_lookup_is_called_every_time() -> None:
    calls = count()
    memo = warmed(calls, seconds=0)
    assert memo(3) == (3, 1)
    assert memo(3) == (3, 1)
    assert next(calls) == 10


def test_kept_answers_tell_equal_inputs_of_different_types_apart() -> None:
    memo = warmed(count(), seconds=100)
    whole, _ = memo(1)
    real, _ = memo(1.0)
    assert (type(whole), type(real)) == (int, float)


def test_sampled_answers_tell_equal_inputs_of_different_types_apart() -> None:
    memo = sampling(count(), seconds=100)
    whole, _ = memo(1)
    real, _ = memo(1.0)
    assert (type(whole), type(real)) == (int, float)


def test_a_setting_is_part_of_the_input() -> None:
    calls = count()
    memo = warmed(calls, seconds=100)
    assert memo(3, scale=2) == (3, 2)
    assert memo(3, scale=2) == (3, 2)
    assert memo(3) == (3, 1)
    assert next(calls) == 10


def test_a_setting_is_part_of_the_input_while_sampling() -> None:
    memo = sampling(count(), seconds=100)
    assert memo(3) == (3, 1)
    assert memo(3, scale=2) == (3, 2)


def test_an_unhashable_input_ends_the_sampling() -> None:
    calls = count()
    memo = sampling(calls, seconds=100)
    assert memo([1]) == ([1], 1)
    assert memo(2) == (2, 1)
    assert memo(2) == (2, 1)
    assert next(calls) == 3


def test_kept_answers_compute_an_unhashable_input() -> None:
    calls = count()
    memo = warmed(calls, seconds=100)
    assert memo([1]) == ([1], 1)
    assert memo([1]) == ([1], 1)
    assert next(calls) == 10


def test_an_input_hashed_by_identity_is_remembered_by_identity() -> None:
    calls = count()
    memo = sampling(calls, seconds=100)
    held = object()
    assert memo(held) == (held, 1)
    assert memo(held) == (held, 1)
    assert next(calls) == 1


def distinct(
    calls: Iterator[int],
    *,
    seconds: int,
) -> Memo[object, ..., Paired]:
    memo = sampling(calls, seconds=seconds)
    for index in range(WARMUP):
        _ = memo(index)
    return memo


def test_costly_work_is_kept_before_any_input_repeats() -> None:
    calls = count()
    memo = distinct(calls, seconds=100)
    assert memo("late") == ("late", 1)
    assert memo("late") == ("late", 1)
    assert next(calls) == WARMUP + 1


def test_cheap_work_with_no_repeats_is_called_every_time() -> None:
    calls = count()
    memo = distinct(calls, seconds=0)
    assert memo("late") == ("late", 1)
    assert memo("late") == ("late", 1)
    assert next(calls) == WARMUP + 2


def test_kept_answers_that_are_never_asked_again_are_given_up() -> None:
    calls = count()
    memo = distinct(calls, seconds=100)
    for index in range(PROBATION):
        _ = memo(-1 - index)
    assert memo("late") == ("late", 1)
    assert memo("late") == ("late", 1)
    assert next(calls) == WARMUP + PROBATION + 2


def test_kept_answers_that_were_asked_again_stay() -> None:
    calls = count()
    memo = distinct(calls, seconds=100)
    assert memo("early") == ("early", 1)
    assert memo("early") == ("early", 1)
    for index in range(PROBATION):
        _ = memo(-1 - index)
    assert memo("late") == ("late", 1)
    assert memo("late") == ("late", 1)
    assert next(calls) == WARMUP + PROBATION + 2


CALLS: Final = count()


@step
def numbered(text: str) -> tuple[str, int]:
    return text, next(CALLS)


@step
def lines(text: str) -> Iterator[str]:
    return iter(text.splitlines())


def test_a_pure_step_answers_a_repeated_input_from_memory() -> None:
    assert ("a" >> numbered) == ("a" >> numbered)


def test_a_step_that_returns_an_iterator_is_called_every_time() -> None:
    first = "a\nb" >> lines
    again = "a\nb" >> lines
    assert isinstance(first, Ok)
    assert isinstance(again, Ok)
    assert (list(first.value), list(again.value)) == (["a", "b"], ["a", "b"])


def test_a_remembered_step_keeps_its_own_placement() -> None:
    assert step_key(numbered.work) == (__name__, "numbered")
    assert may_move(numbered.work)


@step
def scaled(pair: tuple[str, int], *, by: object = 1) -> tuple[int, object]:
    _, number = pair
    return number, by


@step
def spelled(pair: tuple[str, int]) -> Iterator[str]:
    text, _ = pair
    return iter(text)


def kept_whole(work: object) -> TypeIs[Memo[Never, ..., object]]:
    return isinstance(work, Memo)


def test_a_composed_pipeline_answers_a_repeated_input_from_memory() -> None:
    both = numbered >> scaled
    assert ("b" >> both) == ("b" >> both)


def test_a_pipeline_composed_again_shares_its_answers() -> None:
    first = numbered >> scaled(by=2)
    again = numbered >> scaled(by=2)
    assert kept_whole(first.work)
    assert first.work is again.work


def test_other_settings_get_their_own_answers() -> None:
    assert (numbered >> scaled(by=2)).work is not (
        numbered >> scaled(by=3)
    ).work


def test_a_pipeline_with_an_unhashable_setting_is_not_remembered() -> None:
    assert not kept_whole((numbered >> scaled(by=[2])).work)


def test_a_pipeline_that_ends_in_an_iterator_is_not_remembered() -> None:
    assert not kept_whole((numbered >> spelled).work)
