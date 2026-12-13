from collections.abc import Callable, Mapping
from functools import partial, wraps
from pathlib import Path
from types import CodeType, FunctionType
from typing import Final, Literal, final

import pytest

from std.effect import Effect, Steps, do, effect, settled
from std.placement import may_move, sample_key, should_move
from std.record import record
from std.result import Err, Ok, Result

MILLISECOND: Final = 0.001


@final
@record
class Tally:
    total: int

    def doubled(self, by: int) -> Tally:
        return Tally(total=self.total * by)


def parsed(text: str) -> Result[int, str]:
    return Ok(int(text)) if text.isdigit() else Err(text)


def counted(text: str) -> int:
    return len(text)


def labelled(text: str) -> Literal["empty", "written"]:
    return "written" if text else "empty"


def fetched(text: str) -> Effect[int, str]:
    return settled(Ok(len(text)))


def either(text: str) -> Result[int, str] | Effect[int, str]:
    return Ok(len(text)) if text else settled(Err(text))


def unannotated() -> FunctionType | None:
    match sample_key(counted):
        case CodeType() as code:
            return FunctionType(code, {"__name__": __name__})
        case None:
            return None


@effect
async def awaited(text: str) -> Result[int, str]:
    return await Ok(len(text))


@do
def stepped(text: str) -> Steps[int, str]:
    found = yield from fetched(text)
    return found


def logged[**P, T](work: Callable[P, T]) -> Callable[P, T]:
    @wraps(work)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        return work(*args, **kwargs)

    return wrapped


@logged
def counted_quietly(text: str) -> int:
    return len(text)


@logged
def fetched_quietly(text: str) -> Effect[int, str]:
    return fetched(text)


def counter() -> Callable[[str], int]:
    def inner(text: str) -> int:
        return len(text)

    return inner


MOVING: Final[Mapping[str, object]] = {
    "returns a result": parsed,
    "returns a plain value": counted,
    "returns a literal": labelled,
    "partial": partial(counted),
    "partial of a partial": partial(partial(parsed)),
    "bound method": Tally(total=1).doubled,
    "wrapper of a plain step": counted_quietly,
}

STAYING: Final[Mapping[str, object]] = {
    "returns an effect": fetched,
    "returns a result or an effect": either,
    "unannotated": unannotated(),
    "effect decorator": awaited,
    "effect do": stepped,
    "wrapper of an effect step": fetched_quietly,
    "partial of an effect step": partial(fetched),
    "lambda": lambda text="": text + "!",
    "closure": counter(),
    "builtin": len,
    "builtin method": "text".upper,
    "stdlib function": Path.read_text,
    "stdlib bound method": Path("text").read_text,
    "class": Tally,
}


@pytest.mark.parametrize("step", MOVING.values(), ids=MOVING.keys())
def test_a_step_that_returns_a_result_or_a_plain_value_may_move(
    step: object,
) -> None:
    assert may_move(step)


@pytest.mark.parametrize("step", STAYING.values(), ids=STAYING.keys())
def test_a_step_that_may_run_work_or_has_no_declared_return_stays(
    step: object,
) -> None:
    assert not may_move(step)


def test_closures_of_one_function_share_one_sample_key() -> None:
    keys = {sample_key(counter()) for _ in range(10_000)}
    assert len(keys) == 1


def test_a_partial_a_bound_method_and_a_wrapper_share_their_function_key() -> (
    None
):
    assert sample_key(partial(counted)) == sample_key(counted)
    assert sample_key(Tally(total=2).doubled) == sample_key(
        Tally(total=3).doubled
    )
    assert sample_key(counted_quietly) != sample_key(fetched_quietly)


def test_a_builtin_has_no_sample_key() -> None:
    assert sample_key(len) is None


def test_one_slow_sample_among_fast_ones_does_not_move_a_step() -> None:
    samples = [2.2 * MILLISECOND, 0.01 * MILLISECOND, 0.01 * MILLISECOND]
    assert not should_move(samples, crossing=0.2 * MILLISECOND)


def test_a_step_slower_than_crossing_on_its_last_three_samples_moves() -> None:
    samples = [1 * MILLISECOND] * 3
    assert should_move(samples, crossing=0.2 * MILLISECOND)


def test_only_the_last_three_samples_count() -> None:
    samples = [0.01 * MILLISECOND] + [1 * MILLISECOND] * 3
    assert should_move(samples, crossing=0.2 * MILLISECOND)


def test_a_step_with_no_samples_does_not_move() -> None:
    assert not should_move([], crossing=0.2 * MILLISECOND)
