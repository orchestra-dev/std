from collections.abc import Sequence
from pathlib import Path
from typing import Final

from std.codec import text
from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import collect
from std.files import optional, read
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import keyed, otherwise, step, streamed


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


NOTES: Final = "# One\ntext\n# Two\n"


def test_pure_steps_give_a_result_at_once() -> None:
    assert NOTES >> titles >> at_least(count=2) == Ok(
        FrozenList(("One", "Two"))
    )


def test_the_same_steps_follow_a_file_read_on_every_path(
    tmp_path: Path,
) -> None:
    notes, absent = tmp_path / "notes.md", tmp_path / "absent.md"
    _ = notes.write_text(NOTES)
    contents = optional(read >> text) >> otherwise("") >> titles
    found = streamed((notes, absent)) >> keyed(contents) ^ collect(
        FrozenOrderedDict
    )
    assert (found > run) == Ok(
        FrozenOrderedDict((
            (notes, FrozenList(("One", "Two"))),
            (absent, FrozenList[str]()),
        ))
    )
