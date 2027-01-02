from operator import add
from typing import Final

from std.consumers import Empty, NoMatch, find_where, fold, maximum
from std.result import Err, Ok
from std.runtime import run
from std.stream import step, streamed


@step
def length(word: str) -> int:
    return len(word)


LONG: Final = 4


def long(size: int) -> bool:
    return size > LONG


def test_a_stream_is_consumed_into_one_value() -> None:
    sizes = streamed(("pipe", "effect", "run")) >> length
    assert (sizes ^ maximum() > run) == Ok(6)
    assert (sizes ^ fold(int, step=add) > run) == Ok(13)
    assert (sizes ^ find_where(long) > run) == Ok(6)
    nothing = streamed(()) >> length
    assert (nothing ^ maximum() > run) == Err(Empty())
    assert (nothing ^ find_where(long) > run) == Err(NoMatch())
