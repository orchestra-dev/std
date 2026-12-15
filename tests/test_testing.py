from typing import Never, assert_never, final, override

import pytest
from hypothesis import find, given, strategies

from std.codec import as_type, as_value, json
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.record import record
from std.result import Err, Ok, Result
from std.testing import register_strategies


@final
@record
class Example:
    values: FrozenList[int]
    labels: FrozenOrderedSet[str]
    lookup: FrozenOrderedDict[str, int]


@pytest.fixture(scope="module")
def example_strategy() -> strategies.SearchStrategy[Example]:
    register_strategies()
    return strategies.from_type(Example)


@given(data=strategies.data())
def test_generated_record_round_trips_through_json(
    example_strategy: strategies.SearchStrategy[Example],
    *,
    data: strategies.DataObject,
) -> None:
    example = data.draw(example_strategy)
    encoded = as_value[json.Value](example) >> json.encode
    assert isinstance(encoded, Ok)
    assert (json.decode(encoded.value) >> as_type[Example]) == Ok(example)
    assert isinstance(example.values, FrozenList)
    assert all(isinstance(item, int) for item in example.values)
    assert isinstance(example.labels, FrozenOrderedSet)
    assert all(isinstance(item, str) for item in example.labels)
    assert isinstance(example.lookup, FrozenOrderedDict)
    assert all(
        isinstance(key, str) and isinstance(item, int)
        for key, item in example.lookup.items()
    )


@final
@record
class Outcomes:
    result: Result[int, str]
    success: Result[int, Never]
    failure: Result[Never, str]
    direct_success: Ok[int, str]
    direct_failure: Err[str, int]


@pytest.fixture(scope="module")
def outcomes_strategy() -> strategies.SearchStrategy[Outcomes]:
    register_strategies()
    return strategies.from_type(Outcomes)


@given(data=strategies.data())
def test_result_strategies_follow_requested_type_arguments(
    outcomes_strategy: strategies.SearchStrategy[Outcomes],
    *,
    data: strategies.DataObject,
) -> None:
    outcomes = data.draw(outcomes_strategy)
    assert isinstance(outcomes.direct_success.value, int)
    assert isinstance(outcomes.direct_failure.error, str)
    assert isinstance(outcomes.success, Ok)
    assert isinstance(outcomes.failure, Err)
    match outcomes.result:
        case Ok(found):
            assert isinstance(found, int)
        case Err(error):
            assert isinstance(error, str)
        case _:
            assert_never(outcomes.result)


def _draw_nonempty(requested: type[object]) -> object:
    return find(strategies.from_type(requested), bool)


def test_bare_mapping_draws_a_none_key_and_value() -> None:
    register_strategies()
    assert _draw_nonempty(FrozenOrderedDict) == FrozenOrderedDict.of({
        None: None
    })


@final
@record
class Unhashable:
    value: int

    @override
    def __hash__(self) -> int:
        raise TypeError


@final
@record
class HashableExamples:
    mixed_set: FrozenOrderedSet[int | Unhashable | tuple[Unhashable]]
    mixed_mapping: FrozenOrderedDict[
        int | Unhashable | tuple[Unhashable], Unhashable
    ]
    empty_set: FrozenOrderedSet[tuple[Unhashable]]
    empty_mapping: FrozenOrderedDict[tuple[Unhashable], str]


def _has_entries(example: HashableExamples) -> bool:
    return bool(example.mixed_set and example.mixed_mapping)


def test_only_hashable_elements_and_keys_enter_the_collections() -> None:
    register_strategies()
    example = find(strategies.from_type(HashableExamples), _has_entries)
    assert all(isinstance(element, int) for element in example.mixed_set)
    assert all(isinstance(key, int) for key in example.mixed_mapping)
    assert all(
        isinstance(item, Unhashable) for item in example.mixed_mapping.values()
    )
    assert example.empty_set == FrozenOrderedSet()
    assert example.empty_mapping == FrozenOrderedDict()
