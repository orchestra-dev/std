from types import MappingProxyType
from typing import assert_type

from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    FrozenOrderedSet,
    Membership,
    OrderedMapping,
    OrderedSequence,
    ReadableCollection,
    ReadableMapping,
    ReadableSequence,
)


def _mapping(mapping: ReadableMapping[str, int]) -> None:
    _ = assert_type(mapping.get("row"), int | None)
    _ = assert_type(mapping.get("absent", ""), int | str)
    assert "row" in mapping
    assert tuple(mapping) == tuple(mapping.keys()) == ("row",)
    assert tuple(mapping.items()) == (("row", 1),)
    assert tuple(mapping.values()) == (1,)


def _sequence(sequence: ReadableSequence[int]) -> None:
    _ = assert_type(sequence[1:], ReadableSequence[int])
    assert tuple(sequence[1:]) == (2,)


def _collection(collection: ReadableCollection[int]) -> None:
    assert len(collection) == 2
    assert tuple(collection) == (1, 2)


def _membership(membership: Membership[int]) -> None:
    assert 1 in membership


def test_readable_contracts_accept_builtin_and_std_collections() -> None:
    _mapping({"row": 1})
    _mapping(MappingProxyType({"row": 1}))
    _mapping(frozendict() | {"row": 1})
    ordered_mapping: OrderedMapping[str, int] = FrozenOrderedDict((("row", 1),))
    _mapping(ordered_mapping)
    _sequence([1, 2])
    _sequence((1, 2))
    ordered_sequence: OrderedSequence[int] = FrozenList((1, 2))
    _sequence(ordered_sequence)
    _collection([1, 2])
    _collection(FrozenOrderedSet((1, 2)))
    _membership({1, 2})
    _membership(FrozenOrderedSet((1, 2)))
