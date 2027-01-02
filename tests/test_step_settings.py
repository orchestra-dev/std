from pathlib import Path
from typing import Never, assert_type

from std import blocking
from std.collections import FrozenList
from std.effect import Effect, settled
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import (
    Pipeline,
    Pure,
    PureSettings,
    PureStep,
    Settings,
    Step,
    Stream,
    step,
)
lazy from std.collections import OrderedSequence


@step
def length(text: str) -> int:
    return len(text)


@step
def padded(text: str, *, width: int = 3, fill: str = ".") -> str:
    return text.ljust(width, fill)


@step
def suffixed(text: str, *, suffix: str) -> str:
    return f"{text}{suffix}"


@step
def shorter_than(text: str, *, limit: int) -> Result[str, ValueError]:
    return Ok(text) if len(text) < limit else Err(ValueError(text))


@blocking.step(catching=OSError)
def names_in(folder: Path) -> FrozenList[str]:
    return FrozenList.of(sorted(entry.name for entry in folder.iterdir()))


@blocking.step(catching=OSError)
def names_ending(folder: Path, *, suffix: str) -> OrderedSequence[str]:
    return FrozenList.of(
        name
        for name in sorted(entry.name for entry in folder.iterdir())
        if name.endswith(suffix)
    )


@blocking.step
def halved(number: int, *, odd: str = "odd") -> Result[int, str]:
    return Err(odd) if number % 2 else Ok(number // 2)


def test_a_step_without_settings_is_piped_bare() -> None:
    _ = assert_type(length, PureStep[str, [], int, Never, int])
    assert not isinstance(length, Pipeline)
    assert ("four" >> length) == Ok(4)


def test_default_settings_apply_when_the_step_is_piped_bare() -> None:
    found = "ab" >> padded
    _ = assert_type(found, Result[str, Never])
    assert found == Ok("ab.")


def test_the_call_supplies_settings_and_the_pipe_supplies_the_input() -> None:
    wide = padded(width=5)
    _ = assert_type(wide, Pure[str, str])
    assert not callable(wide)
    assert ("ab" >> wide) == Ok("ab...")
    assert ("ab" >> padded(width=4, fill="-")) == Ok("ab--")
    assert ("ab" >> padded()) == Ok("ab.")
    assert ("ab" >> padded) == Ok("ab.")


def test_a_step_with_required_settings_is_configured_before_piping() -> None:
    assert isinstance(suffixed, PureSettings)
    _ = assert_type(suffixed(suffix="!"), Pure[str, str])
    found = "ab" >> suffixed(suffix="!") >> length
    _ = assert_type(found, Result[int, Never])
    assert found == Ok(3)


def test_configured_steps_keep_their_failures_and_compose() -> None:
    short = shorter_than(limit=3) >> padded(width=4) >> suffixed(suffix="!")
    _ = assert_type(short, Pure[str, str, ValueError])
    assert ("ab" >> short) == Ok("ab..!")
    failed = "abc" >> short
    assert isinstance(failed, Err)
    assert failed.error.args == ("abc",)


def test_every_kind_of_source_reaches_a_configurable_step() -> None:
    assert (Ok("ab") >> padded) == Ok("ab.")
    assert (settled(Ok("ab")) >> padded > run) == Ok("ab.")
    rows = ("a", "ab") >> padded
    _ = assert_type(rows, Stream[str])
    assert (rows ^ FrozenList > run) == Ok(FrozenList("a..", "ab."))
    after = settled(Ok("abcd")) >> (length >> str) >> padded
    assert (after > run) == Ok("4..")
    streamed_after = (("a", "ab") >> length >> str) >> padded(width=2)
    assert (streamed_after ^ FrozenList > run) == Ok(FrozenList("1.", "2."))


def test_a_callable_without_a_signature_is_a_step() -> None:
    stepped = step(str)
    assert (4 >> stepped) == Ok("4")


def test_a_blocking_step_runs_on_a_worker_and_keeps_its_failure(
    tmp_path: Path,
) -> None:
    _ = (tmp_path / "b.toml").write_text("")
    _ = (tmp_path / "a.txt").write_text("")
    _ = assert_type(names_in, Step[Path, [], FrozenList[str], OSError])
    assert (tmp_path >> names_in > run) == Ok(FrozenList("a.txt", "b.toml"))
    missing = tmp_path / "missing" >> names_in > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)


def test_a_blocking_step_takes_settings(tmp_path: Path) -> None:
    _ = (tmp_path / "b.toml").write_text("")
    _ = (tmp_path / "a.txt").write_text("")
    assert isinstance(names_ending, Settings)
    found = tmp_path >> names_ending(suffix=".toml") >> len
    _ = assert_type(found, Effect[int, OSError])
    assert (found > run) == Ok(1)


def test_a_blocking_step_keeps_a_returned_result() -> None:
    _ = assert_type(8 >> halved, Effect[int, str])
    assert (8 >> halved > run) == Ok(4)
    assert (3 >> halved > run) == Err("odd")
    assert (3 >> halved(odd="uneven") > run) == Err("uneven")
