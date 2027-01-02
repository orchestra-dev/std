from pathlib import Path
from typing import Final

from std.codec import text
from std.files import File
from std.result import Ok
from std.runtime import exit_status, run

MISSING: Final = 3


def test_the_runtime_starts_once_at_the_edge_of_the_program(
    tmp_path: Path,
) -> None:
    source, target = tmp_path / "source.txt", tmp_path / "target.txt"
    copy = File(source) >> text >> File(target)
    missing = copy > run
    assert exit_status(missing, codes={FileNotFoundError: MISSING}) == MISSING
    _ = source.write_text("text")
    copied = copy > run
    assert (copied, exit_status(copied)) == (Ok("text"), 0)
    assert target.read_text() == "text"
