from os import listdir
from pathlib import Path
from threading import get_ident
from typing import assert_type

from std import blocking
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, settled
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import Pipeline, Settings, Step, Stream, step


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
    return FrozenList(sorted(listdir(folder)))


@blocking.step(catching=OSError)
def names_ending(folder: Path, *, suffix: str) -> FrozenList[str]:
    return FrozenList(
        name for name in sorted(listdir(folder)) if name.endswith(suffix)
    )


@blocking.step
def worker_thread(_: object, *, main: int = 0) -> bool:
    return get_ident() != main


@blocking.step
def halved(number: int, *, odd: str = "odd") -> Result[int, str]:
    return Err(odd) if number % 2 else Ok(number // 2)


def test_a_step_without_settings_is_piped_bare() -> None:
    _ = assert_type(length, Step[str, [], int])
    assert isinstance(length, Pipeline)
    assert ("four" >> length > run) == Ok(4)


def test_default_settings_apply_when_the_step_is_piped_bare() -> None:
    work = "ab" >> padded
    _ = assert_type(work, Effect[str])
    assert (work > run) == Ok("ab.")


def test_the_call_supplies_settings_and_the_pipe_supplies_the_input() -> None:
    wide = padded(width=5)
    _ = assert_type(wide, Pipeline[str, str])
    assert not callable(wide)
    assert ("ab" >> wide > run) == Ok("ab...")
    assert ("ab" >> padded(width=4, fill="-") > run) == Ok("ab--")
    assert ("ab" >> padded() > run) == Ok("ab.")
    assert ("ab" >> padded > run) == Ok("ab.")


def test_a_step_with_required_settings_is_configured_before_piping() -> None:
    assert isinstance(suffixed, Settings)
    _ = assert_type(suffixed(suffix="!"), Pipeline[str, str])
    work = "ab" >> suffixed(suffix="!") >> length
    _ = assert_type(work, Effect[int])
    assert (work > run) == Ok(3)


def test_configured_steps_keep_their_failures_and_compose() -> None:
    short = shorter_than(limit=3) >> padded(width=4) >> suffixed(suffix="!")
    _ = assert_type(short, Pipeline[str, str, ValueError])
    assert ("ab" >> short > run) == Ok("ab..!")
    failed = "abc" >> short > run
    assert isinstance(failed, Err)
    assert failed.error.args == ("abc",)


def test_every_kind_of_source_reaches_a_configurable_step() -> None:
    assert (Ok("ab") >> padded > run) == Ok("ab.")
    assert (settled(Ok("ab")) >> padded > run) == Ok("ab.")
    rows = ("a", "ab") >> padded
    _ = assert_type(rows, Stream[str])
    assert (rows ^ collect() > run) == Ok(FrozenList(("a..", "ab.")))
    after = "abcd" >> (length >> str) >> padded
    assert (after > run) == Ok("4..")
    streamed_after = (("a", "ab") >> length >> str) >> padded(width=2)
    assert (streamed_after ^ collect() > run) == Ok(FrozenList(("1.", "2.")))


def test_a_callable_without_a_signature_is_a_step() -> None:
    stepped = step(dir)
    assert isinstance(stepped, Pipeline)
    assert (None >> stepped > run) == Ok(dir(None))


def test_a_blocking_step_runs_on_a_worker_and_keeps_its_failure(
    tmp_path: Path,
) -> None:
    _ = (tmp_path / "b.toml").write_text("")
    _ = (tmp_path / "a.txt").write_text("")
    _ = assert_type(names_in, Step[Path, [], FrozenList[str], OSError])
    assert (tmp_path >> names_in > run) == Ok(FrozenList(("a.txt", "b.toml")))
    missing = tmp_path / "missing" >> names_in > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    assert (None >> worker_thread(main=get_ident()) > run) == Ok(True)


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
