from typing import final

import pytest

from std.collections import FrozenList
from std.record import fill, record


@final
@record
class Words:
    items: FrozenList[str]
    count: int

    def __init__(self, *items: str) -> None:
        fill(self, {"items": FrozenList.of(items), "count": len(items)})


@final
@record
class Partial:
    items: FrozenList[str]
    count: int

    def __init__(self, *items: str) -> None:
        fill(self, {"items": FrozenList.of(items)})


def test_a_record_constructor_fills_its_declared_fields() -> None:
    words = Words("git", "status")
    assert words.items == FrozenList("git", "status")
    assert words == Words("git", "status")
    assert hash(words) == hash(Words("git", "status"))
    assert words != Words("git")


def test_fill_refuses_a_missing_field() -> None:
    with pytest.raises(TypeError, match="takes exactly its fields"):
        _ = Partial("git")


def test_fill_refuses_a_name_that_is_not_a_field() -> None:
    with pytest.raises(TypeError, match="takes exactly its fields"):
        fill(Words("git"), {"items": FrozenList(), "count": 0, "extra": 1})
