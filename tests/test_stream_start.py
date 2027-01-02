from pathlib import Path
from typing import assert_type

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect
from std.result import Ok
from std.runtime import run
from std.stream import Stream, step, streamed


@step
def letters(word: str, /, *, upper: bool = False) -> Stream[str]:
    return streamed(FrozenList(word.upper() if upper else word))


@step
def stem(path: Path, /) -> str:
    return path.stem


def test_a_value_piped_into_a_stream_step_gives_the_stream() -> None:
    found = "abc" >> letters
    _ = assert_type(found, Stream[str])
    assert run(found ^ collect()) == Ok(FrozenList(("a", "b", "c")))


def test_settings_keep_the_stream() -> None:
    found = "abc" >> letters(upper=True)
    _ = assert_type(found, Stream[str])
    assert run(found ^ collect()) == Ok(FrozenList(("A", "B", "C")))


def test_a_pipeline_that_ends_in_a_stream_step_gives_the_stream() -> None:
    found = Path("abc.txt") >> (stem >> letters)
    assert run(found ^ collect()) == Ok(FrozenList(("a", "b", "c")))


def test_a_result_piped_into_a_stream_step_stays_one_effect() -> None:
    found = Ok("abc") >> letters
    _ = assert_type(found, Effect[Stream[str]])
    assert isinstance(found, Effect)
