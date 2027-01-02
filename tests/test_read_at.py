from pathlib import Path
from typing import assert_type, final

from std.codec import Json, decode, encode
from std.effect import Effect
from std.files import File, Log, New, read, text
from std.record import record
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Resource, step


@final
@record
class Config:
    name: str


@step
def shouted(text: str) -> str:
    return text.upper()


def test_a_named_place_starts_a_pipeline(tmp_path: Path) -> None:
    source, target = tmp_path / "source", tmp_path / "target"
    _ = source.write_text("hello")
    copy = File(source) >> text >> shouted >> File(target)
    _ = assert_type(copy, Effect[str, OSError | Malformed])
    assert not target.exists()
    assert (copy > run) == Ok("HELLO")
    assert target.read_text() == "HELLO"


def test_a_step_translates_what_a_place_holds(tmp_path: Path) -> None:
    path = tmp_path / "config.json"
    _ = path.write_text('{"name":"lane"}')
    place = File(path)
    _ = assert_type(place, Resource[OSError])
    words = place >> text
    config = place >> decode(Json(Config))
    _ = assert_type(words, Effect[str, OSError | Malformed])
    _ = assert_type(config, Effect[Config, OSError | Malformed])
    assert (place > run) == Ok(b'{"name":"lane"}')
    assert (words > run) == Ok('{"name":"lane"}')
    assert (config > run) == Ok(Config(name="lane"))


def test_a_named_place_reads_as_the_piped_path_does(tmp_path: Path) -> None:
    path = tmp_path / "document"
    named = File(path) >> text
    piped = path >> read >> text
    assert (named > run).failing_as(type) == Err(FileNotFoundError)
    assert (piped > run).failing_as(type) == Err(FileNotFoundError)
    _ = path.write_bytes(b"\xff")
    assert (named > run) == (piped > run)
    assert (named > run) == Err(
        Malformed(message=f"{path}: Invalid UTF-8 at byte 0")
    )
    _ = path.write_text("first")
    assert (named > run) == (piped > run) == Ok("first")
    _ = path.write_text("second")
    assert (named > run) == Ok("second")


def test_a_write_hands_on_what_it_wrote(tmp_path: Path) -> None:
    target = File(tmp_path / "config.json")
    config = Config(name="lane")
    saved = config >> encode(Json) >> target
    _ = assert_type(saved, Effect[str, OSError | Malformed])
    assert (saved > run) == (target >> text > run)
    assert (target >> decode(Json(Config)) > run) == Ok(config)


def test_one_resource_serves_both_ends_of_a_pipe(tmp_path: Path) -> None:
    notes = File(tmp_path / "notes")
    assert ("quiet" >> notes > run) == Ok("quiet")
    assert (notes >> text >> shouted >> notes > run) == Ok("QUIET")
    assert (notes > run) == Ok(b"QUIET")
    copy = notes >> File(tmp_path / "copy")
    assert (copy > run) == Ok(b"QUIET")
    assert (tmp_path / "copy").read_text() == "QUIET"


def test_the_resource_says_how_it_writes(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    assert ("one\n" >> Log(path) > run) == Ok("one\n")
    assert (b"two\n" >> Log(path) > run) == Ok(b"two\n")
    assert (Log(path) > run) == Ok(b"one\ntwo\n")
    assert ("new" >> File(path) > run) == Ok("new")
    assert (New(path) > run) == Ok(b"new")
    assert ("again" >> New(path) > run).failing_as(type) == Err(FileExistsError)
    assert path.read_text() == "new"
