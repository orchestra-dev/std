from collections.abc import Sequence
from pathlib import Path
from typing import Final, assert_type, final

from std import blocking
from std.collections import FrozenList
from std.effect import Effect, Steps, do, settled
from std.files import read, write
from std.record import error, stateful
from std.result import Err, Ok, Result, catching
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, Pure, Stream, each, pipe, step, streamed
lazy from std.collections import OrderedSequence


@step
def titles(text: str, *, marker: str = "# ") -> OrderedSequence[str]:
    return FrozenList.of(
        line.removeprefix(marker)
        for line in text.splitlines()
        if line.startswith(marker)
    )


@step
def at_least(
    found: Sequence[str],
    *,
    count: int,
) -> Result[FrozenList[str], ValueError]:
    if len(found) < count:
        short = len(found)
        return Err(ValueError(short))
    return Ok(FrozenList.of(found))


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
    assert (work ^ FrozenList > run) == Ok(
        FrozenList("- One\n- Two\n", "- Three\n")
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
    texts = (TEXT, "# Three\n") >> pipe ^ FrozenList
    work = texts >> each(titles >> listing)
    assert (work > run) == Ok(FrozenList("- One\n- Two\n", "- Three\n"))


@step
@do
def kept(
    found: Sequence[str],
    *,
    minimum: int = 1,
) -> Steps[FrozenList[str], ValueError]:
    checked = yield from settled(Ok(found) >> at_least(count=minimum))
    return checked


@blocking.step(catching=OSError)
def text_of(path: Path, *, encoding: str = "utf-8") -> str:
    return path.read_text(encoding=encoding)


@step
def paired[T](value: T) -> tuple[T, T]:
    return value, value


@step
def later[T](value: T) -> Effect[T]:
    return settled(Ok(value))


def contents(
    source: Path,
    *,
    minimum: int,
) -> Effect[str, OSError | ValueError]:
    return (
        source
        >> text_of(encoding="utf-8")
        >> titles
        >> kept(minimum=minimum)
        >> listing
    )


def test_one_decorator_serves_pure_blocking_and_effect_steps(
    tmp_path: Path,
) -> None:
    source = tmp_path / "doc.md"
    _ = source.write_text(TEXT)
    assert (contents(source, minimum=2) > run) == Ok("- One\n- Two\n")
    short = contents(source, minimum=3) > run
    assert isinstance(short, Err)
    assert isinstance(short.error, ValueError)
    missing = contents(tmp_path / "absent.md", minimum=1) > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)


def test_an_effect_step_is_lazy_from_a_value_and_takes_settings() -> None:
    found = FrozenList("One")
    work = Ok(found) >> kept
    _ = assert_type(work, Effect[FrozenList[str], ValueError])
    assert (work > run) == Ok(found)
    strict = Ok(found) >> kept(minimum=2)
    _ = assert_type(strict, Effect[FrozenList[str], ValueError])
    assert isinstance(strict > run, Err)
    assert ("a" >> paired) == Ok(("a", "a"))
    generic = "a" >> later
    assert (generic > run) == Ok("a")


type Loaded = Effect[str]


@step
def loaded(text: str) -> Loaded:
    return settled(Ok(text))


def test_an_alias_for_an_effect_makes_a_lazy_step() -> None:
    work = TEXT >> loaded
    _ = assert_type(work, Effect[str])
    assert (work > run) == Ok(TEXT)


def test_a_return_type_mixing_both_kinds_is_refused() -> None:
    def either(text: str) -> Effect[str] | Result[str, KeyError]:
        return Ok(text) if text else settled(Ok(text))

    refused = catching(TypeError)(step)(either)
    assert isinstance(refused, Err)
    assert "mixes the two" in str(refused.error)


def test_a_pure_step_stays_marked_inside_a_lazy_pipeline() -> None:
    joined = streamed((TEXT,)) >> titles >> at_least(count=2) ^ FrozenList
    assert (joined > run) == Ok((("One", "Two"),))


@final
@stateful
class Heading:
    text: str


@step
def shouted(found: Heading) -> str:
    return found.text.upper()


@step
def suffix(path: Path) -> str:
    return path.suffix


@step
def doubled(number: int) -> int:
    return number * 2


@final
@error
class OddError(Exception):
    number: int


@step
def halved(number: int) -> Result[int, OddError]:
    if number % 2:
        return Err(OddError(number=number))
    return Ok(number // 2)


def test_each_kind_of_value_gives_its_result_at_once() -> None:
    assert Heading(text="one") >> shouted == Ok("ONE")
    assert Path("notes.md") >> suffix == Ok(".md")
    assert 4 >> doubled >> halved >> halved == Ok(2)
    assert 3 >> doubled >> halved >> halved == Err(OddError(number=3))


def test_the_same_pure_steps_give_the_same_result_however_built() -> None:
    named = doubled >> halved >> halved
    assert 12 >> named == 12 >> doubled >> halved >> halved
    assert 12 >> named == 12 >> (doubled >> halved >> halved)
    assert 3 >> named == Err(OddError(number=3))


def test_a_collection_still_streams_through_a_pure_step() -> None:
    found = (FrozenList(1, 2) >> doubled ^ FrozenList) > run

    assert found == Ok(FrozenList(2, 4))
