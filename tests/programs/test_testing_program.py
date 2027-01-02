from typing import final

import pytest
from hypothesis import given, strategies

from std.codec import Json, decode, encode
from std.collections import FrozenList, FrozenOrderedDict
from std.record import record
from std.result import Ok
from std.runtime import run
from std.testing import register_strategies


@final
@record
class Inventory:
    names: FrozenList[str]
    counts: FrozenOrderedDict[str, int]


@pytest.fixture(scope="module")
def inventories() -> strategies.SearchStrategy[Inventory]:
    register_strategies()
    return strategies.from_type(Inventory)


@given(data=strategies.data())
def test_any_generated_record_survives_a_round_trip(
    inventories: strategies.SearchStrategy[Inventory],
    *,
    data: strategies.DataObject,
) -> None:
    inventory = data.draw(inventories)
    there = encode(Json(Inventory))
    back = decode(Json(Inventory))
    assert (inventory >> there >> back > run) == Ok(inventory)
    assert isinstance(inventory.names, FrozenList)
    assert isinstance(inventory.counts, FrozenOrderedDict)
