from pathlib import Path
from typing import Final, assert_type

import pytest

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.consumers import ordered, taken, tallied, until
from std.effect import Effect
from std.files import files_under, read
from std.result import Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Gathering, kept, keyed, streamed

NUMBERS: Final[FrozenList[int]] = FrozenList((3, 1, 3))
WORDS: Final[FrozenList[str]] = FrozenList(("b", "a", "b", "c"))


def python(path: Path) -> bool:
    return path.suffix == ".py"


def size(pair: tuple[Path, str]) -> int:
    _, text = pair
    return -len(text)


def name(pair: tuple[Path, str]) -> str:
    path, _ = pair
    return path.name


def distance(number: int) -> int:
    return abs(number - 3)


def big(number: int) -> bool:
    return number > 2


def tree(root: Path) -> Path:
    (root / "pkg").mkdir()
    _ = (root / "pkg" / "a.py").write_text("aaa")
    _ = (root / "pkg" / "b.py").write_text("b")
    _ = (root / "pkg" / "c.py").write_text("cccc")
    _ = (root / "pkg" / "notes.md").write_text("n")
    return root


def test_a_stream_closes_straight_into_a_collection() -> None:
    listed = streamed(NUMBERS) ^ FrozenList
    _ = assert_type(listed, Effect[FrozenList[int]])
    assert (listed > run) == Ok(FrozenList((3, 1, 3)))
    distinct = streamed(NUMBERS) ^ FrozenOrderedSet
    _ = assert_type(distinct, Effect[FrozenOrderedSet[int]])
    assert (distinct > run) == Ok(FrozenOrderedSet((3, 1)))


def test_the_two_largest_files_of_a_folder(tmp_path: Path) -> None:
    root = tree(tmp_path)
    largest = (
        files_under(root) >> kept(python) >> keyed(read(str))
        ^ ordered(by=size)
        ^ taken(2)
        ^ FrozenOrderedDict
    )
    _ = assert_type(
        largest, Effect[FrozenOrderedDict[Path, str], OSError | Malformed]
    )
    assert (largest > run) == Ok(
        FrozenOrderedDict((
            (root / "pkg" / "c.py", "cccc"),
            (root / "pkg" / "a.py", "aaa"),
        ))
    )


def test_parts_apply_in_the_order_written() -> None:
    numbers = streamed(FrozenList((5, 1, 4, 2, 3)))
    assert (numbers ^ ordered(by=distance) ^ taken(2) ^ FrozenList > run) == Ok(
        FrozenList((3, 4))
    )
    assert (numbers ^ taken(2) ^ ordered(by=distance) ^ FrozenList > run) == Ok(
        FrozenList((5, 1))
    )
    assert (numbers ^ ordered(by=int) ^ until(big) ^ FrozenList > run) == Ok(
        FrozenList((1, 2, 3))
    )


def test_taking_first_stops_the_stream_early() -> None:
    pulled = list[int]()

    def noted(number: int) -> int:
        pulled.append(number)
        return number

    first = streamed((1, 2, 3, 4)) >> noted ^ taken(2) ^ FrozenList
    assert (first > run) == Ok(FrozenList((1, 2)))
    assert pulled == [1, 2]


def test_a_reduction_closes_the_step() -> None:
    gathering = streamed(WORDS) ^ taken(3)
    _ = assert_type(gathering, Gathering[str])
    assert (gathering ^ tallied() > run) == Ok(
        FrozenOrderedDict((("b", 2), ("a", 1)))
    )


def test_a_set_must_be_ordered_before_it_is_limited() -> None:
    unordered = streamed(frozenset((3, 1, 2))) >> distance
    with pytest.raises(TypeError, match="no order"):
        _ = unordered ^ taken(2)
    with pytest.raises(TypeError, match="no order"):
        _ = unordered ^ until(big)
    smallest = unordered ^ ordered(by=int) ^ taken(2) ^ FrozenList
    assert (smallest > run) == Ok(FrozenList((0, 1)))
