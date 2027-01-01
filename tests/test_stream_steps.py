from collections.abc import Sequence
from typing import Final, assert_type

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect
from std.result import Ok
from std.runtime import run
from std.stream import Stream, chunked, kept, step, streamed, taken, until

NUMBERS: Final[Sequence[int]] = (1, 2, 3, 4, 5, 6)


def even(number: int) -> bool:
    return number % 2 == 0


def large(number: int) -> bool:
    return number > 4


@step
def doubled(number: int) -> int:
    return number * 2


def test_whole_stream_steps_read_in_the_pipe() -> None:
    chosen = streamed(NUMBERS) >> kept(even) >> taken(2) >> doubled ^ collect()
    _ = assert_type(chosen, Effect[FrozenList[int]])
    assert (chosen > run) == Ok((4, 8))


def test_a_stream_step_follows_an_item_step() -> None:
    chosen = streamed(NUMBERS) >> doubled >> kept(large) >> taken(1)
    _ = assert_type(chosen, Stream[int])
    assert (chosen ^ collect() > run) == Ok((6,))


def test_until_ends_with_the_first_match() -> None:
    before = streamed(NUMBERS) >> until(large) ^ collect()
    assert (before > run) == Ok((1, 2, 3, 4, 5))


def test_chunked_groups_items() -> None:
    groups = streamed(NUMBERS) >> chunked(4)
    _ = assert_type(groups, Stream[FrozenList[int]])
    assert (groups ^ collect() > run) == Ok(((1, 2, 3, 4), (5, 6)))
