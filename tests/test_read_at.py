from pathlib import Path
from typing import assert_type, final

from std.codec import Json
from std.effect import Effect
from std.files import File, read
from std.record import record
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import step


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
    copy = File(source, str) >> shouted >> File(target, str)
    _ = assert_type(copy, Effect[str, OSError | Malformed])
    assert not target.exists()
    assert (copy > run) == Ok("HELLO")
    assert target.read_text() == "HELLO"


def test_each_kind_of_content_reads_from_a_named_place(tmp_path: Path) -> None:
    path = tmp_path / "config.json"
    _ = path.write_text('{"name":"lane"}')
    raw = File(path, bytes)
    text = File(path, str)
    config = File(path, Json(Config))
    _ = assert_type(raw, File[bytes, OSError])
    _ = assert_type(text, File[str])
    _ = assert_type(config, File[Config])
    assert (raw > run) == Ok(b'{"name":"lane"}')
    assert (text > run) == Ok('{"name":"lane"}')
    assert (config > run) == Ok(Config(name="lane"))


def test_a_named_place_reads_as_the_piped_path_does(tmp_path: Path) -> None:
    path = tmp_path / "document"
    named = File(path, str)
    piped = path >> read(str)
    assert (named > run).failing_as(type) == Err(FileNotFoundError)
    assert (piped > run).failing_as(type) == Err(FileNotFoundError)
    _ = path.write_bytes(b"\xff")
    assert (named > run) == (piped > run)
    _ = path.write_text("first")
    assert (named > run) == (piped > run) == Ok("first")
    _ = path.write_text("second")
    assert (named > run) == Ok("second")


def test_a_write_hands_its_value_on(tmp_path: Path) -> None:
    target = File(tmp_path / "config.json", Json(Config))
    config = Config(name="lane")
    saved = config >> target
    _ = assert_type(saved, Effect[Config, OSError | Malformed])
    assert (saved > run) == Ok(config)
    assert (target > run) == Ok(config)


def test_one_resource_serves_both_ends_of_a_pipe(tmp_path: Path) -> None:
    notes = File(tmp_path / "notes", str)
    assert ("quiet" >> notes > run) == Ok("quiet")
    assert (notes >> shouted >> notes > run) == Ok("QUIET")
    assert (notes > run) == Ok("QUIET")
    copy = notes >> File(tmp_path / "copy", str)
    assert (copy > run) == Ok("QUIET")
    assert (tmp_path / "copy").read_text() == "QUIET"
