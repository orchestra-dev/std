from pathlib import Path
from typing import assert_type, final

from std.codec import Json
from std.effect import Effect
from std.files import read, write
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
    copy = read(str, at=source) >> shouted >> write(str, to=target)
    _ = assert_type(copy, Effect[Path, OSError | Malformed])
    assert not target.exists()
    assert (copy > run) == Ok(target)
    assert target.read_text() == "HELLO"


def test_each_kind_of_content_reads_from_a_named_place(tmp_path: Path) -> None:
    path = tmp_path / "config.json"
    _ = path.write_text('{"name":"lane"}')
    raw = read(bytes, at=path)
    text = read(str, at=path)
    config = read(Json(Config), at=path)
    _ = assert_type(raw, Effect[bytes, OSError])
    _ = assert_type(text, Effect[str, OSError | Malformed])
    _ = assert_type(config, Effect[Config, OSError | Malformed])
    assert (raw > run) == Ok(b'{"name":"lane"}')
    assert (text > run) == Ok('{"name":"lane"}')
    assert (config > run) == Ok(Config(name="lane"))


def test_a_named_place_reads_as_the_piped_path_does(tmp_path: Path) -> None:
    path = tmp_path / "document"
    named = read(str, at=path)
    piped = path >> read(str)
    assert (named > run).failing_as(type) == Err(FileNotFoundError)
    assert (piped > run).failing_as(type) == Err(FileNotFoundError)
    _ = path.write_bytes(b"\xff")
    assert (named > run) == (piped > run)
    _ = path.write_text("first")
    assert (named > run) == (piped > run) == Ok("first")
    _ = path.write_text("second")
    assert (named > run) == Ok("second")


def test_a_write_hands_its_place_to_a_read(tmp_path: Path) -> None:
    target = tmp_path / "config.json"
    config = Config(name="lane")
    checked = config >> write(Json(Config), to=target) >> read(Json(Config))
    _ = assert_type(checked, Effect[Config, OSError | Malformed])
    assert (checked > run) == Ok(config)
