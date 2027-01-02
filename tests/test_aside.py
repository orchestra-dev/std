from pathlib import Path
from typing import assert_type, final

from std.codec import Json, decode, encode
from std.collections import FrozenList
from std.effect import Effect
from std.files import File, Log, published
from std.record import record
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, aside, step


@final
@record
class Config:
    name: str
    jobs: int = 1


@step
def jobs(config: Config) -> int:
    return config.jobs


def test_a_side_pipe_hands_on_what_came_in(tmp_path: Path) -> None:
    out = tmp_path / "config.json"
    saved = aside(encode(Json(Config)) >> File(out))
    _ = assert_type(saved, Pipeline[Config, Config, OSError | Malformed])
    counted = Config(name="lane", jobs=4) >> saved >> jobs
    _ = assert_type(counted, Effect[int, OSError | Malformed])
    assert (counted > run) == Ok(4)
    assert out.read_text() == '{"$type":"Config","name":"lane","jobs":4}'


def test_a_failing_side_pipe_fails_the_pipeline(tmp_path: Path) -> None:
    missing = tmp_path / "absent" / "config.json"
    counted = (
        Config(name="lane")
        >> aside(encode(Json(Config)) >> File(missing))
        >> jobs
    )
    found = counted > run
    assert isinstance(found, Err)
    assert isinstance(found.error, FileNotFoundError)


def test_a_side_pipe_runs_once_for_each_stream_item(tmp_path: Path) -> None:
    log = tmp_path / "log"
    lengths = (
        ("one\n", "three\n") >> aside(Pipeline(str.upper) >> Log(log)) >> len
    )
    assert (lengths ^ FrozenList > run) == Ok(FrozenList(4, 6))
    assert log.read_text() == "ONE\nTHREE\n"


def test_published_reads_back_through_an_effect(tmp_path: Path) -> None:
    out = tmp_path / "config.json"
    written = encode(Json(Config)) >> File(out)
    checked = published[written](File(out) >> decode(Json(Config)))
    _ = assert_type(checked, Pipeline[Config, Config, OSError | Malformed])
    config = Config(name="lane", jobs=9)
    assert (config >> checked > run) == Ok(config)
