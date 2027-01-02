from pathlib import Path
from typing import Annotated, final

from std.codec import Json, Toml, decode, validated
from std.fields import Length, Range
from std.files import read, write
from std.record import record
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed, camel, keyed


@final
@keyed(camel)
@record
class Limits:
    max_jobs: Annotated[int, Range(least=1, most=64)]
    queue_name: Annotated[str, Length(least=1)] = "default"


def test_a_document_is_read_checked_and_written_as_a_record(
    tmp_path: Path,
) -> None:
    source, target = tmp_path / "limits.toml", tmp_path / "limits.json"
    _ = source.write_text("maxJobs = 8\n")
    export = read(Toml(Limits)) >> write(Json(Limits), mode="replace")
    assert (source >> export >> target > run) == Ok(None)
    assert target.read_text() == (
        '{"$type":"Limits","maxJobs":8,"queueName":"default"}'
    )
    decoded = '{"maxJobs":8}' >> decode(Json(Limits)) > run
    assert isinstance(decoded, Ok)
    assert (decoded.value.max_jobs, decoded.value.queue_name) == (8, "default")
    refused = validated({"maxJobs": 0}, Limits)
    assert isinstance(refused, Err)
    assert isinstance(refused.error, Malformed)
