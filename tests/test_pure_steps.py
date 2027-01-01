from pathlib import Path
from collections.abc import Callable, Sequence
from typing import Final, assert_type, cast

import pytest

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, settled
from std.files import read, write
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, Pure, Stream, each, pipe, step, streamed


@step
def titles(text: str, *, marker: str = "# ") -> FrozenList[str]:
    return FrozenList(
        line.removeprefix(marker)
        for line in text.splitlines()
        if line.startswith(marker)
    )


@step
def at_least(
    found: Sequence[str], *, count: int
) -> Result[FrozenList[str], ValueError]:
    if len(found) < count:
        return Err(ValueError(len(found)))
    return Ok(FrozenList(found))


@step
def listing(found: Sequence[str]) -> str:
    return "".join(f"- {title}\n" for title in found)


TEXT: Final = "# One\ntext\n# Two\n"


def test_a_pure_pipeline_gives_its_result_at_once() -> None:
    found = TEXT >> titles >> at_least(count=2) >> listing
    _ = assert_type(found, Result[str, ValueError])
    assert found == Ok("- One\n- Two\n")


def test_pure_steps_compose_into_a_pure_pipeline() -> None:
    chain = titles >> at_least(count=2) >> listing
    _ = assert_type(chain, Pure[str, str, ValueError])
    assert (TEXT >> chain) == Ok("- One\n- Two\n")


def test_a_result_enters_a_pure_pipeline_as_a_result() -> None:
    found = Ok(TEXT) >> titles(marker="## ") >> at_least(count=1)
    _ = assert_type(found, Result[FrozenList[str], ValueError])
    assert isinstance(found, Err)


def test_pure_steps_join_a_lazy_pipeline() -> None:
    reading = read(str) >> titles >> listing
    _ = assert_type(reading, Pipeline[Path, str, OSError | Malformed])
    work = streamed((TEXT, "# Three\n")) >> titles >> listing
    _ = assert_type(work, Stream[str])
    assert (work ^ collect() > run) == Ok(
        FrozenList(("- One\n- Two\n", "- Three\n"))
    )


def test_a_pure_step_before_a_writer_stays_lazy(tmp_path: Path) -> None:
    target = tmp_path / "contents.md"
    work = TEXT >> titles >> listing >> write(str, mode="replace") >> target
    _ = assert_type(work, Effect[None, OSError | Malformed])
    assert not target.exists()
    assert (work > run) == Ok(None)
    assert target.read_text() == "- One\n- Two\n"


def test_a_failed_result_skips_the_pure_steps() -> None:
    failed: Result[str, KeyError] = Err(KeyError("absent"))
    found = failed >> titles >> listing
    _ = assert_type(found, Result[str, KeyError])
    assert found is failed or found == failed


def test_each_takes_a_pure_step() -> None:
    texts = (TEXT, "# Three\n") >> pipe ^ collect()
    work = texts >> each(titles >> listing)
    assert (work > run) == Ok(FrozenList(("- One\n- Two\n", "- Three\n")))


def test_a_function_declared_to_return_an_effect_is_not_a_pure_step() -> None:
    def later(text: str) -> Effect[str]:
        return settled(Ok(text))

    with pytest.raises(TypeError, match="A @step function is pure"):
        _ = step(cast("Callable[[str], str]", later))
    assert (TEXT >> Pipeline(later) > run) == Ok(TEXT)
