from collections.abc import Sequence
from pathlib import Path
from typing import Final

from std.collections import FrozenList, FrozenOrderedDict
from std.files import optional, read, text
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import keyed, otherwise, step, streamed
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


NOTES: Final = "# One\ntext\n# Two\n"


def test_pure_steps_give_a_result_at_once() -> None:
    assert NOTES >> titles >> at_least(count=2) == Ok(FrozenList("One", "Two"))


def test_the_same_steps_follow_a_file_read_on_every_path(
    tmp_path: Path,
) -> None:
    notes, absent = tmp_path / "notes.md", tmp_path / "absent.md"
    _ = notes.write_text(NOTES)
    contents = optional(read >> text) >> otherwise("") >> titles
    found = streamed((notes, absent)) >> keyed(contents) ^ FrozenOrderedDict
    assert (found > run) == Ok(
        FrozenOrderedDict(
            (notes, FrozenList("One", "Two")), (absent, FrozenList[str]())
        )
    )
