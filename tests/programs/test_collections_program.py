from typing import Final

from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    FrozenOrderedSet,
    Relation,
    inverted,
)
from std.consumers import grouped, related, tallied

IMPORTS: Final = FrozenList((
    ("files", "effect"),
    ("files", "result"),
    ("stream", "effect"),
    ("files", "effect"),
))


def test_pairs_are_reduced_into_frozen_collections() -> None:
    uses = IMPORTS ^ related()
    assert uses == Relation((
        ("files", "effect"),
        ("files", "result"),
        ("stream", "effect"),
    ))
    assert uses.at("files") == FrozenOrderedSet(("effect", "result"))
    assert inverted(uses).at("effect") == FrozenOrderedSet(("files", "stream"))
    assert IMPORTS ^ tallied() == FrozenOrderedDict((
        (("files", "effect"), 2),
        (("files", "result"), 1),
        (("stream", "effect"), 1),
    ))
    by_length = FrozenList(("files", "stream", "effect")) ^ grouped(by=len)
    assert FrozenList(by_length.keys()) == FrozenList((5, 6))
