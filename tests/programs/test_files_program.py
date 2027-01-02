from pathlib import Path

from std.codec import text
from std.files import (
    File,
    ensured_directory,
    file_size,
    optional,
    read,
    unlinked,
)
from std.result import Ok
from std.runtime import run
from std.stream import otherwise


def test_a_file_is_written_read_measured_and_removed(tmp_path: Path) -> None:
    folder = tmp_path / "cache"
    entry = folder / "entry.txt"
    assert (folder >> ensured_directory > run) == Ok(None)
    assert ("text" >> File(entry) > run) == Ok("text")
    assert (File(entry) >> text > run) == Ok("text")
    assert (entry >> file_size > run) == Ok(4)
    assert (entry >> unlinked > run) == Ok(None)
    assert (entry >> optional(read >> text) >> otherwise("") > run) == Ok("")
