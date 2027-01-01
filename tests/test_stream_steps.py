from collections.abc import Sequence
from typing import Final, assert_type

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect
from std.result import Ok
from std.runtime import run
from std.stream import Stream, kept, step, streamed

NUMBERS: Final[Sequence[int]] = (1, 2, 3, 4, 5, 6)


def even(number: int) -> bool:
    return number % 2 == 0


def large(number: int) -> bool:
    return number > 4


@step
def doubled(number: int) -> int:
    return number * 2


def test_kept_reads_in_the_pipe() -> None:
    chosen = streamed(NUMBERS) >> kept(even) >> doubled ^ collect()
    _ = assert_type(chosen, Effect[FrozenList[int]])
    assert (chosen > run) == Ok((4, 8, 12))


def test_kept_follows_an_item_step() -> None:
    chosen = streamed(NUMBERS) >> doubled >> kept(large)
    _ = assert_type(chosen, Stream[int])
    assert (chosen ^ collect() > run) == Ok((6, 8, 10, 12))
