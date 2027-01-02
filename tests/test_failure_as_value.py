from pathlib import Path
from typing import assert_type

from std.codec import text
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect
from std.files import optional, read, unlinked
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, Stream, otherwise


@Pipeline
def whole(text: str) -> Result[int, ValueError | KeyError]:
    if text == "missing":
        return Err(KeyError(text))
    return Ok(int(text)) if text.isdigit() else Err(ValueError(text))


def test_a_step_turns_a_named_failure_into_a_value() -> None:
    lenient = whole.on(KeyError) | Ok(0)
    _ = assert_type(lenient, Pipeline[str, int, ValueError])
    assert ("7" >> lenient > run) == Ok(7)
    assert ("missing" >> lenient > run) == Ok(0)
    other = "seven" >> lenient > run
    assert isinstance(other, Err)
    assert isinstance(other.error, ValueError)


def test_the_handler_of_a_step_failure_receives_the_failure() -> None:
    described = whole.on(ValueError) | str
    _ = assert_type(described, Pipeline[str, int | str, KeyError])
    assert ("seven" >> described > run) == Ok("seven")


def test_a_recovering_step_composes_and_streams() -> None:
    lenient = whole.on(KeyError) | Ok(0)
    described = lenient >> str
    assert ("4" >> described > run) == Ok("4")
    rows = ("1", "missing", "3") >> lenient
    _ = assert_type(rows, Stream[int, ValueError])
    assert (rows ^ collect() > run) == Ok(FrozenList((1, 0, 3)))


def test_an_optional_read_gives_none_for_an_absent_file(
    tmp_path: Path,
) -> None:
    present = tmp_path / "present.txt"
    _ = present.write_text("text")
    found = present >> optional(read >> text)
    _ = assert_type(found, Effect[str | None, OSError | Malformed])
    assert (found > run) == Ok("text")
    assert (tmp_path / "absent.txt" >> optional(read >> text) > run) == Ok(None)
    unreadable = tmp_path >> optional(read >> text) > run
    assert isinstance(unreadable, Err)
    assert isinstance(unreadable.error, IsADirectoryError)


def test_otherwise_supplies_the_default_for_an_absent_value(
    tmp_path: Path,
) -> None:
    settings = optional(read >> text) >> otherwise("default")
    _ = assert_type(settings, Pipeline[Path, str, OSError | Malformed])
    assert (tmp_path / "absent.txt" >> settings > run) == Ok("default")


def test_an_optional_removal_accepts_an_absent_file(tmp_path: Path) -> None:
    assert (tmp_path / "absent.txt" >> optional(unlinked) > run) == Ok(None)
