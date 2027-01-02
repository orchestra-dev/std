from collections.abc import Sequence
from pathlib import Path
from typing import assert_type

from std.codec import text
from std.collections import FrozenOrderedDict
from std.consumers import collect
from std.effect import Effect
from std.files import optional, read
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import keyed, step, streamed


@step
def length(text: str) -> int:
    return len(text)


@step
def whole(text: str, *, base: int = 10) -> Result[int, ValueError]:
    if not text.isdigit():
        return Err(ValueError(text))
    return Ok(int(text, base))


def texts(
    paths: Sequence[Path],
) -> Effect[FrozenOrderedDict[Path, str | None], OSError | Malformed]:
    return streamed(paths) >> keyed(optional(read >> text)) ^ collect(
        FrozenOrderedDict
    )


def test_files_are_read_into_a_mapping_beside_their_paths(
    tmp_path: Path,
) -> None:
    first, absent, last = (tmp_path / name for name in ("a", "none", "b"))
    _ = first.write_text("one")
    _ = last.write_text("two")
    found = texts((first, absent, last)) > run
    assert found == Ok(
        FrozenOrderedDict(((first, "one"), (absent, None), (last, "two")))
    )


def test_a_pure_step_is_keyed_in_a_stream() -> None:
    sizes = streamed(("a", "bcd")) >> keyed(length) ^ collect(FrozenOrderedDict)
    _ = assert_type(sizes, Effect[FrozenOrderedDict[str, int]])
    assert (sizes > run) == Ok(FrozenOrderedDict((("a", 1), ("bcd", 3))))


def test_a_keyed_step_keeps_settings_and_failures() -> None:
    numbers = streamed(("11", "x")) >> keyed(whole(base=2)) ^ collect(
        FrozenOrderedDict
    )
    failed = numbers > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)
    single = "11" >> keyed(whole(base=2))
    _ = assert_type(single, Effect[tuple[str, int], ValueError])
    assert (single > run) == Ok(("11", 3))


def test_plain_collect_still_gives_a_list() -> None:
    pairs = streamed(("a",)) >> keyed(length) ^ collect()
    assert (pairs > run) == Ok((("a", 1),))
