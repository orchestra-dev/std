from collections.abc import Iterator
from itertools import count
from typing import Final, final

from std._memo import WARMUP, Memo
from std._placement import may_move, step_key
from std.result import Ok
from std.stream import step


@final
class Ticking:
    __slots__ = ("now",)

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        self.now += 1
        return self.now


@final
class Counted:
    __slots__ = ("calls", "clock", "seconds")

    def __init__(self, *, clock: Ticking, seconds: float) -> None:
        self.calls = 0
        self.clock: Final = clock
        self.seconds: Final = seconds

    def __call__(self, value: object, *, scale: int = 1) -> tuple[object, int]:
        self.calls += 1
        self.clock.now += self.seconds
        return value, scale


def warmed(
    *, seconds: float
) -> tuple[Memo[object, tuple[object, int]], Counted]:
    clock = Ticking()
    work = Counted(clock=clock, seconds=seconds)
    memo = Memo[object, tuple[object, int]](work, clock=clock)
    for index in range(WARMUP):
        _ = memo(index % 8)
    return memo, work


def test_a_repeated_input_is_computed_once_while_sampling() -> None:
    _, work = warmed(seconds=100)
    assert work.calls == 8


def test_slow_repeated_work_keeps_its_answers() -> None:
    memo, work = warmed(seconds=100)
    assert memo(3) == (3, 1)
    assert memo(3) == (3, 1)
    assert work.calls == 9


def test_work_cheaper_than_a_lookup_is_called_every_time() -> None:
    memo, work = warmed(seconds=0)
    assert memo(3) == (3, 1)
    assert memo(3) == (3, 1)
    assert work.calls == 10


def test_kept_answers_tell_equal_inputs_of_different_types_apart() -> None:
    memo, _ = warmed(seconds=100)
    assert memo(1) == (1, 1)
    assert type(memo(1.0)[0]) is float
    assert type(memo(True)[0]) is bool


def test_sampled_answers_tell_equal_inputs_of_different_types_apart() -> None:
    clock = Ticking()
    memo = Memo[object, tuple[object, int]](
        Counted(clock=clock, seconds=100), clock=clock
    )
    assert type(memo(1)[0]) is int
    assert type(memo(1.0)[0]) is float


def test_a_setting_is_part_of_the_input() -> None:
    memo, work = warmed(seconds=100)
    assert memo(3, scale=2) == (3, 2)
    assert memo(3, scale=2) == (3, 2)
    assert memo(3) == (3, 1)
    assert work.calls == 10


def test_an_unhashable_input_is_computed_without_sampling() -> None:
    clock = Ticking()
    work = Counted(clock=clock, seconds=100)
    memo = Memo[object, tuple[object, int]](work, clock=clock)
    assert memo([1]) == ([1], 1)
    assert memo(2) == (2, 1)
    assert memo(2) == (2, 1)
    assert work.calls == 3


def test_a_kept_memo_computes_an_unhashable_input() -> None:
    memo, work = warmed(seconds=100)
    assert memo([1]) == ([1], 1)
    assert memo([1]) == ([1], 1)
    assert work.calls == 10


@final
class Plain:
    __slots__ = ()


def test_an_input_hashed_by_identity_is_computed_every_time() -> None:
    clock = Ticking()
    work = Counted(clock=clock, seconds=100)
    memo = Memo[object, tuple[object, int]](work, clock=clock)
    held = Plain()
    assert memo(held) == (held, 1)
    assert memo(held) == (held, 1)
    assert work.calls == 2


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
    assert list(first.value) == list(again.value) == ["a", "b"]


def test_a_remembered_step_keeps_its_own_placement() -> None:
    assert step_key(numbered.work) == (__name__, "numbered")
    assert may_move(numbered.work)
