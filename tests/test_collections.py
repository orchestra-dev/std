import collections.abc
from collections.abc import Mapping, Sequence
from copy import deepcopy
from importlib.resources import files
from itertools import count
from operator import add
from pathlib import Path
from sys import executable
from typing import Final, Never, TypedDict, assert_type, final, override

import pytest
from hypothesis import given, strategies
from nodejs_wheel.executable import call_node
from pydantic import BaseModel, TypeAdapter, ValidationError

from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    FrozenOrderedSet,
    OrderedCollection,
    OrderedMapping,
    OrderedSequence,
    OrderedSet,
    Relation,
    inverted,
    scanned,
)
from std.consumers import duplicated, grouped, tallied, totalled
from std.record import record

words: Final = strategies.lists(strategies.text(max_size=2), max_size=8)
tables: Final = strategies.dictionaries(
    strategies.text(max_size=2), strategies.integers(), max_size=8
)


TESTS: Final = Path(__file__).parent

NESTED_PAIRS: Final = TESTS / "fixtures" / "nested_pairs.txt"

TYPE_CHECK_BUDGET_SECONDS: Final = 30

SCALE_ITEMS: Final = 10**6
SCALE_DISTINCT: Final = 10**4

SHELF: Final = b'{"titles":[2,1],"tags":["b","a"],"rows":{"top":[3]}}'


class ShelfModel(BaseModel):
    titles: FrozenList[int]
    tags: FrozenOrderedSet[str]
    rows: FrozenOrderedDict[str, FrozenList[int]]


@final
@record
class ShelfRecord:
    titles: FrozenList[int]
    tags: FrozenOrderedSet[str]
    rows: FrozenOrderedDict[str, FrozenList[int]]


class ShelfDict(TypedDict, closed=True):
    titles: FrozenList[int]
    tags: FrozenOrderedSet[str]
    rows: FrozenOrderedDict[str, FrozenList[int]]


type Shelf = ShelfModel | ShelfRecord | ShelfDict

SHELVES: Final = FrozenList(ShelfModel, ShelfRecord, ShelfDict)


type PairKeyed = FrozenOrderedDict[tuple[str, int], bytes]
type Paired = FrozenOrderedDict[str, int]
type Tallied = FrozenOrderedDict[str, int]
type GroupedByLength = FrozenOrderedDict[int, FrozenList[str]]
type Summed = FrozenOrderedDict[str, int]
type Measured = FrozenOrderedDict[str, float]


def unique(values: Sequence[str]) -> FrozenList[str]:
    return FrozenList.of(dict.fromkeys(values))


@given(words)
def test_set_keeps_first_occurrence_order(values: Sequence[str]) -> None:
    items = FrozenOrderedSet.of(values)
    assert FrozenList.of(items) == unique(values)
    assert FrozenList.of(reversed(items)) == unique(values)[::-1]
    assert len(items) == len(unique(values))
    assert all(value in items for value in values)


@given(words, words)
def test_set_operations_keep_left_then_right_order(
    left: Sequence[str],
    right: Sequence[str],
) -> None:
    a, b = FrozenOrderedSet.of(left), FrozenOrderedSet.of(right)
    only_left = FrozenList.of(item for item in unique(left) if item not in b)
    only_right = FrozenList.of(item for item in unique(right) if item not in a)
    assert FrozenList.of(a & b) == FrozenList.of(
        item for item in unique(left) if item in b
    )
    assert FrozenList.of(a | b) == unique((*left, *right))
    assert FrozenList.of(a - b) == only_left
    assert FrozenList.of(a ^ b) == (*only_left, *only_right)
    assert isinstance(a | b, FrozenOrderedSet)


@given(words, words)
def test_set_equality_ignores_order(
    left: Sequence[str],
    right: Sequence[str],
) -> None:
    a, b = FrozenOrderedSet.of(left), FrozenOrderedSet.of(right)
    same = set(left) == set(right)
    assert (a == b) is same
    assert (a <= b) is (set(left) <= set(right))
    turned = FrozenOrderedSet.of(reversed(left))
    assert hash(turned) == hash(a)
    assert hash(a) == hash(frozenset(left))


HASHES: Final = count()


@final
class Restless:
    __slots__ = ()

    @override
    def __hash__(self) -> int:
        return next(HASHES)


def test_a_set_hashes_its_items_once() -> None:
    held = FrozenOrderedSet(Restless())
    assert hash(held) == hash(held)


@given(tables, tables)
def test_dict_keeps_insertion_order_and_last_value(
    first: Mapping[str, int],
    later: Mapping[str, int],
) -> None:
    table = FrozenOrderedDict(*first.items(), *later.items())
    expected = {**first, **later}
    assert FrozenList.of(table.items()) == FrozenList.of(expected.items())
    assert FrozenList.of(table) == FrozenList.of(expected)
    assert FrozenList.of(table.values()) == FrozenList.of(expected.values())
    assert FrozenList.of(reversed(table)) == FrozenList.of(reversed(expected))
    listed = FrozenList.of(table.items())
    items = reversed(listed)
    expected_items = reversed(expected.items())
    assert FrozenList.of(items) == FrozenList.of(expected_items)
    values = reversed(table.values())
    expected_values = reversed(expected.values())
    assert FrozenList.of(values) == FrozenList.of(expected_values)
    assert table == expected
    assert len(table) == len(expected)


@given(tables, tables)
def test_dict_merge_matches_dict_merge(
    left: Mapping[str, int],
    right: Mapping[str, int],
) -> None:
    merged = FrozenOrderedDict.of(left) | right
    expected = {**left, **right}
    assert FrozenList.of(merged.items()) == FrozenList.of(expected.items())
    assert isinstance(merged, FrozenOrderedDict)


@given(tables, tables)
def test_dict_hash_ignores_order(
    first: Mapping[str, int],
    later: Mapping[str, int],
) -> None:
    table = FrozenOrderedDict(*first.items(), *later.items())
    joined = FrozenList.of({**first, **later}.items())
    backwards = FrozenOrderedDict.of_pairs(reversed(joined))
    assert table == backwards
    assert hash(table) == hash(backwards)


@given(tables, words)
def test_views_are_ordered_sets(
    entries: Mapping[str, int],
    other: Sequence[str],
) -> None:
    table = FrozenOrderedDict.of(entries)
    keys = table.keys()
    assert isinstance(keys, OrderedSet)
    assert isinstance(table.values(), OrderedCollection)
    assert isinstance(table.items(), OrderedSet)
    assert FrozenList.of(keys | FrozenOrderedSet.of(other)) == unique((
        *table,
        *other,
    ))
    listed = FrozenList.of(table)
    assert FrozenList.of(reversed(keys)) == FrozenList.of(reversed(listed))


@given(words, words)
def test_list_operations_stay_frozen_lists(
    left: Sequence[str],
    right: Sequence[str],
) -> None:
    a, b = FrozenList.of(left), FrozenList.of(right)
    assert isinstance(a + b, FrozenList)
    assert a + b == (*left, *right)
    assert isinstance(a * 2, FrozenList)
    assert a * 2 == (*left, *left)
    assert isinstance(2 * a, FrozenList)
    assert isinstance(a[1:], FrozenList)
    assert a[1:] == FrozenList.of(left[1:])
    assert hash(a) == hash(FrozenList.of(left))
    if left:
        assert next(iter(a)) == next(iter(left))


def test_capabilities() -> None:
    assert isinstance(FrozenList(), OrderedSequence)
    assert isinstance(FrozenList(), tuple)
    assert isinstance(FrozenOrderedSet(), collections.abc.Set)
    assert isinstance(FrozenOrderedDict(), OrderedMapping)
    assert isinstance(FrozenOrderedDict(), Mapping)
    assert not isinstance(frozenset(), OrderedSet)
    assert not isinstance((), OrderedCollection)


def test_representations() -> None:
    assert repr(FrozenList("a")) == "FrozenList('a')"
    assert repr(FrozenOrderedSet("b", "a")) == "FrozenOrderedSet('b', 'a')"
    assert (
        repr(FrozenOrderedDict.of({"b": 1})) == "FrozenOrderedDict.of({'b': 1})"
    )


def test_tuple_keys_and_pairs_infer_their_types() -> None:
    pair_keyed = FrozenOrderedDict.of({("a", 1): b"x"})
    paired = FrozenOrderedDict.of_pairs({"a": 1}.items())
    _ = assert_type(pair_keyed, PairKeyed)
    _ = assert_type(paired, Paired)


@given(words)
def test_tally_counts_each_item_in_first_seen_order(
    values: Sequence[str],
) -> None:
    counts = iter(values) ^ tallied()
    assert FrozenList.of(counts.items()) == FrozenList.of(
        (value, values.count(value)) for value in unique(values)
    )


@given(words)
def test_grouped_keeps_first_seen_keys_and_input_order(
    values: Sequence[str],
) -> None:
    groups = iter(values) ^ grouped(by=len)
    assert FrozenList.of(groups.items()) == FrozenList.of(
        (size, FrozenList.of(value for value in values if len(value) == size))
        for size in FrozenOrderedSet.of(map(len, values))
    )


def scale_key(item: int) -> int:
    return item % SCALE_DISTINCT


def test_tally_and_grouped_scale_to_a_million_items() -> None:
    items = range(SCALE_ITEMS)
    keys = range(SCALE_DISTINCT)
    repeats = SCALE_ITEMS // SCALE_DISTINCT
    counts = (item % SCALE_DISTINCT for item in items) ^ tallied()
    groups = items ^ grouped(by=scale_key)
    assert FrozenList.of(counts.items()) == FrozenList.of(
        (key, repeats) for key in keys
    )
    assert FrozenList.of(groups.items()) == FrozenList.of(
        (key, FrozenList.of(range(key, SCALE_ITEMS, SCALE_DISTINCT)))
        for key in keys
    )


def length(word: str) -> int:
    return len(word)


@given(words)
def test_tally_and_grouped_infer_their_types(values: Sequence[str]) -> None:
    _ = assert_type(values ^ tallied(), Tallied)
    _ = assert_type(values ^ grouped(by=length), GroupedByLength)


def first(pair: tuple[str, int]) -> str:
    key, _ = pair
    return key


def second(pair: tuple[str, int]) -> int:
    _, amount = pair
    return amount


def test_totals_sums_each_key_in_first_seen_order() -> None:
    sums = iter((("a", 1), ("b", 2), ("a", 3))) ^ totalled(by=first, of=second)
    assert FrozenList.of(sums.items()) == FrozenList(("a", 4), ("b", 2))


def one(_: str) -> int:
    return 1


def half(_: str) -> float:
    return 0.5


@given(words)
def test_totals_of_ones_is_tally(values: Sequence[str]) -> None:
    sums = iter(values) ^ totalled(by=str, of=one)
    assert FrozenList.of(sums.items()) == FrozenList.of(
        (values ^ tallied()).items()
    )


@given(words)
def test_totals_infers_int_or_float_totals(values: Sequence[str]) -> None:
    _ = assert_type(values ^ totalled(by=str, of=len), Summed)
    _ = assert_type(values ^ totalled(by=str, of=half), Measured)


@pytest.mark.parametrize(
    ("items", "repeated"),
    [("abba", ("b", "a")), ("abab", ("a", "b")), ("aaab", ("a",)), ("abc", ())],
)
def test_duplicates_reports_each_repeat_once_at_its_second_sight(
    items: str,
    repeated: Sequence[str],
) -> None:
    assert (iter(items) ^ duplicated()) == FrozenList.of(repeated)


@pytest.mark.parametrize(
    ("limit", "repeated", "tail"),
    [
        (0, "", "ABBBACA"),
        (1, "B", "BACA"),
        (2, "BA", "CA"),
        (3, "BA", ""),
        (None, "BA", ""),
    ],
)
def test_duplicates_stops_at_the_requested_number_of_distinct_repeats(
    limit: int | None,
    repeated: str,
    tail: str,
) -> None:
    items = iter("ABBBACA")
    found = items ^ duplicated(at_most=limit)
    _ = assert_type(found, FrozenList[str])
    assert found == FrozenList.of(repeated)
    assert FrozenList.of(items) == FrozenList.of(tail)


def test_a_repeated_none_is_distinct_from_no_duplicate() -> None:
    assert ((None, "a", None) ^ duplicated(at_most=1)) == FrozenList(None)
    assert ((None, "a") ^ duplicated(at_most=1)) == FrozenList()


def test_duplicates_rejects_a_negative_limit_before_reading() -> None:
    items = iter("abba")
    with pytest.raises(ValueError, match="islice"):
        _ = items ^ duplicated(at_most=-1)
    assert next(items) == "a"


@given(words)
def test_duplicates_are_the_items_tallied_more_than_once(
    values: Sequence[str],
) -> None:
    assert set(values ^ duplicated()) == {
        value for value, count in (values ^ tallied()).items() if count > 1
    }


def shelved(shelf: Shelf) -> ShelfRecord:
    match shelf:
        case ShelfRecord():
            return shelf
        case ShelfModel():
            return ShelfRecord(
                titles=shelf.titles, tags=shelf.tags, rows=shelf.rows
            )
        case _:
            return ShelfRecord(**shelf)


@pytest.mark.parametrize("schema", SHELVES)
def test_pydantic_reads_and_writes_the_collections(schema: type[Shelf]) -> None:
    adapter = TypeAdapter(schema)
    shelf = adapter.validate_json(SHELF, strict=True)
    assert adapter.dump_json(shelf) == SHELF
    read = shelved(shelf)
    fields = (read.titles, read.tags, read.rows, read.rows.get("top"))
    assert FrozenList.of(map(type, fields)) == (
        FrozenList,
        FrozenOrderedSet,
        FrozenOrderedDict,
        FrozenList,
    )


@pytest.mark.parametrize("schema", SHELVES)
def test_pydantic_keeps_the_first_of_repeated_set_items(
    schema: type[Shelf],
) -> None:
    shelf = TypeAdapter(schema).validate_json(
        b'{"titles":[],"tags":["b","a","b"],"rows":{}}'
    )
    assert FrozenList.of(shelved(shelf).tags) == ("b", "a")


@pytest.mark.parametrize(
    "payload",
    FrozenList(
        b'{"titles":["x"],"tags":[],"rows":{}}',
        b'{"titles":[],"tags":[1],"rows":{}}',
        b'{"titles":[],"tags":[],"rows":{"top":["x"]}}',
    ),
)
def test_pydantic_validates_the_items(payload: bytes) -> None:
    with pytest.raises(ValidationError):
        _ = TypeAdapter(ShelfRecord).validate_json(payload, strict=True)


@pytest.mark.parametrize(
    ("schema", "payload"),
    FrozenList(
        (FrozenList, b'[1,"a"]'),
        (FrozenOrderedSet, b'[1,"a"]'),
        (FrozenOrderedDict, b'{"a":1}'),
    ),
)
def test_pydantic_reads_bare_collections_as_any_items(
    schema: type[
        FrozenList[object]
        | FrozenOrderedSet[object]
        | FrozenOrderedDict[object, object]
    ],
    payload: bytes,
) -> None:
    adapter = TypeAdapter(schema)
    read = adapter.validate_json(payload)
    assert type(read) is schema
    assert adapter.dump_json(read) == payload


def test_nested_pair_generators_type_check_within_budget(
    tmp_path: Path,
) -> None:
    module = tmp_path / "nested_pairs.py"
    _ = module.write_text(NESTED_PAIRS.read_text())
    checked = call_node(
        str(files("basedpyright") / "index.js"),
        "--pythonpath",
        executable,
        str(module),
        return_completed_process=True,
        cwd=TESTS.parent,
        timeout=TYPE_CHECK_BUDGET_SECONDS,
        capture_output=True,
    )
    assert checked.returncode == 0, checked.stdout


def test_scanned_gives_every_running_value_from_the_start() -> None:
    assert (
        scanned([1, 2, 3], start=0, step=add),
        scanned([], start=0, step=add),
    ) == (FrozenList(0, 1, 3, 6), FrozenList(0))


def test_a_set_of_names_is_read_as_a_set_of_names_and_numbers() -> None:
    names = FrozenOrderedSet("b", "a")
    wider: FrozenOrderedSet[str | int] = names
    assert wider is names


def test_a_table_of_names_is_read_as_a_table_of_names_and_numbers() -> None:
    names = FrozenOrderedDict[str, str](("b", "a"))
    wider: FrozenOrderedDict[str, str | int] = names
    read: OrderedMapping[str, str | int] = names
    assert (wider, read, FrozenList.of(read.items())) == (
        names,
        names,
        FrozenList(("b", "a")),
    )


NUMBERS: Final = strategies.lists(strategies.integers())


@given(NUMBERS)
def test_a_copied_set_keeps_its_items_in_order(
    items: Sequence[int],
) -> None:
    found = FrozenOrderedSet.of(items)
    assert tuple(deepcopy(found)) == tuple(found)


edge: Final = strategies.tuples(
    strategies.text(max_size=1), strategies.integers(0, 3)
)
edges: Final = strategies.lists(
    edge,
    max_size=12,
)
type Edge = tuple[str, int]


def source(edge: Edge) -> str:
    key, _ = edge
    return key


@given(edges)
def test_a_relation_keeps_first_seen_keys_and_each_value_once(
    found: Sequence[Edge],
) -> None:
    relation = Relation.of(iter(found))
    assert FrozenList.of(relation.pairs()) == FrozenList.of(
        (key, value)
        for key, members in (found ^ grouped(by=source)).items()
        for value in FrozenOrderedSet.of(value for _, value in members)
    )


@given(edges)
def test_a_relation_gives_no_values_at_a_key_it_lacks(
    found: Sequence[Edge],
) -> None:
    relation = Relation.of(found)
    assert (
        relation.at("absent"),
        FrozenList.of(relation.at(key) for key in relation),
    ) == (FrozenOrderedSet[int](), FrozenList.of(relation.values()))


@given(edges)
def test_inverting_a_relation_twice_keeps_its_pairs(
    found: Sequence[Edge],
) -> None:
    relation = Relation.of(found)
    back = inverted(inverted(relation))
    assert (
        FrozenOrderedSet.of(back.pairs()),
        FrozenOrderedSet.of(inverted(relation).pairs()),
    ) == (
        FrozenOrderedSet.of(relation.pairs()),
        FrozenOrderedSet.of((value, key) for key, value in found),
    )


@given(edges, edges)
def test_a_relation_adds_and_removes_pairs(
    kept: Sequence[Edge],
    other: Sequence[Edge],
) -> None:
    relation = Relation.of(kept)
    assert (
        FrozenOrderedSet.of(relation.including(other).pairs()),
        FrozenOrderedSet.of(relation.without(other).pairs()),
        hash(relation.including(other)),
    ) == (
        FrozenOrderedSet(*kept, *other),
        FrozenOrderedSet.of(pair for pair in kept if pair not in other),
        hash(Relation(*kept, *other)),
    )


def test_a_relation_of_names_is_read_as_one_of_names_and_numbers() -> None:
    names = Relation[str, str](("b", "a"))
    wider: Relation[str, str | int] = names
    read: OrderedMapping[str, FrozenOrderedSet[str | int]] = names
    assert (wider, read, Relation.of(read.pairs())) == (names, names, names)


def test_pydantic_reads_a_relation_as_keys_with_their_values() -> None:
    adapter = TypeAdapter(Relation[str, int])
    read = adapter.validate_json(b'{"b":[2,1],"a":[2]}')
    assert (read, adapter.dump_json(read)) == (
        Relation(("b", 2), ("b", 1), ("a", 2)),
        b'{"b":[2,1],"a":[2]}',
    )


def test_an_empty_set_fits_any_item_type() -> None:
    _ = assert_type(FrozenOrderedSet(), FrozenOrderedSet[Never])
    _ = assert_type(FrozenList(), FrozenList[Never])
    assert not FrozenOrderedSet[str]()
    assert not FrozenOrderedDict[str, int]()
    assert not Relation[str, int]()
