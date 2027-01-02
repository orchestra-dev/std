from pathlib import Path

from std.files import (
    ensured_directory,
    file_size,
    optional,
    read,
    unlinked,
    write,
)
from std.result import Ok
from std.runtime import run
from std.stream import otherwise


def test_a_file_is_written_read_measured_and_removed(tmp_path: Path) -> None:
    folder = tmp_path / "cache"
    entry = folder / "entry.txt"
    assert (folder >> ensured_directory > run) == Ok(None)
    assert ("text" >> write(str, mode="replace") >> entry > run) == Ok(None)
    assert (entry >> read(str) > run) == Ok("text")
    assert (entry >> file_size > run) == Ok(4)
    assert (entry >> unlinked > run) == Ok(None)
    assert (entry >> optional(read(str)) >> otherwise("") > run) == Ok("")
