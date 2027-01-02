from pathlib import Path
from typing import assert_type

from std.collections import FrozenList
from std.effect import Effect
from std.result import Ok
from std.runtime import run
from std.stream import Stream, step, streamed


@step
def letters(word: str, /, *, ending: str = "") -> Stream[str]:
    return streamed(FrozenList.of(word + ending))


@step
def stem(path: Path, /) -> str:
    return path.stem


def test_a_value_piped_into_a_stream_step_gives_the_stream() -> None:
    found = "abc" >> letters
    _ = assert_type(found, Stream[str])
    assert (found ^ FrozenList > run) == Ok(FrozenList("a", "b", "c"))


def test_settings_keep_the_stream() -> None:
    found = "abc" >> letters(ending="d")
    _ = assert_type(found, Stream[str])
    assert (found ^ FrozenList > run) == Ok(FrozenList("a", "b", "c", "d"))


def test_a_pipeline_that_ends_in_a_stream_step_gives_the_stream() -> None:
    found = Path("abc.txt") >> (stem >> letters)
    assert (found ^ FrozenList > run) == Ok(FrozenList("a", "b", "c"))


def test_a_result_piped_into_a_stream_step_stays_one_effect() -> None:
    found = Ok("abc") >> letters
    _ = assert_type(found, Effect[Stream[str]])
    assert isinstance(found, Effect)
