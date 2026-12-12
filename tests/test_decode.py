from datetime import UTC, date, datetime
from math import inf
from typing import Annotated, Final, TypedDict, final
lazy from collections.abc import Mapping, Sequence

import pytest
from pydantic import Field

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import (
    Recoverable,
    closed_record,
    decoded_json,
    decoded_toml,
    validated,
)
from std.record import record
from std.result import Err, Ok, Result
from std.schema import JsonValue, Malformed, TomlValue

TABLE: Final = '{"a": 1}'
A_IS_ONE: Final = Ok(FrozenOrderedDict.of({"a": 1}))


class Pair(TypedDict, closed=True):
    a: int
    b: int


class Entry(TypedDict, total=False, extra_items=TomlValue):
    path: Recoverable[str]
    names: Recoverable[Sequence[str]]


@final
@closed_record
@record
class Closed:
    name: str


@final
@record
class Tool:
    version: int
    owner: Closed
    built: datetime


@final
@record
class Scores:
    points: FrozenList[int]


class Counted(TypedDict, extra_items=int):
    a: int


class Left(TypedDict, closed=True):
    kind: int


class Right(TypedDict, closed=True):
    kind: int


def message(decoded: Result[object, Malformed]) -> str:
    assert isinstance(decoded, Err)
    return decoded.error.message


def value[T](decoded: Result[T, Malformed]) -> T:
    assert isinstance(decoded, Ok)
    return decoded.value


def test_toml_requires_the_declared_field_type() -> None:
    assert decoded_toml("enabled = true", schema=dict[str, bool]) == Ok(
        FrozenOrderedDict.of({"enabled": True})
    )
    assert message(
        decoded_toml('enabled = "true"', schema=dict[str, bool])
    ) == ("Invalid data for dict (1 validation error)")


def test_toml_syntax_error_reports_location_without_content() -> None:
    found = message(
        decoded_toml(
            "private_value = 1\nprivate_value = 2\n", schema=dict[str, bool]
        )
    )
    assert found == "Invalid TOML at line 2, column 18"


def test_toml_keeps_infinity_and_dates() -> None:
    assert decoded_toml("limit = inf", schema=dict[str, float]) == Ok(
        FrozenOrderedDict.of({"limit": inf})
    )
    assert decoded_toml("on = 2026-12-11", schema=dict[str, TomlValue]) == Ok(
        FrozenOrderedDict.of({"on": date(2026, 12, 11)})
    )


@pytest.mark.parametrize(
    "schema", FrozenList((dict[str, object], list[list[object]], int | object))
)
def test_a_schema_that_allows_untyped_values_is_refused(
    schema: type[object],
) -> None:
    name = getattr(schema, "__name__", "")
    refusal = f"The schema for {name} allows untyped values"
    assert message(decoded_json(TABLE, schema=schema)) == refusal
    assert (
        message(validated(FrozenOrderedDict[str, int](), schema=schema))
        == refusal
    )


def test_a_schema_typing_its_added_fields_is_accepted() -> None:
    assert decoded_json('{"a": 1, "b": 2}', schema=Counted) == Ok(
        FrozenOrderedDict.of({"a": 1, "b": 2})
    )


def test_a_schema_that_does_not_compile_is_malformed() -> None:
    assert message(
        validated(
            1, schema=list[Annotated[Left | Right, Field(discriminator="kind")]]
        )
    ).startswith("The schema for list doesn't compile: ")


@pytest.mark.parametrize("token", FrozenList(("NaN", "Infinity", "-Infinity")))
def test_json_rejects_non_json_number_literals(token: str) -> None:
    assert message(decoded_json(f"[{token}]", schema=list[float])) == (
        "Invalid JSON number literal"
    )


def test_json_keeps_non_json_number_literals_inside_strings() -> None:
    source = r'["NaN \"Infinity\"", "-Infinity"]'
    assert value(decoded_json(source, schema=list[str])) == [
        'NaN "Infinity"',
        "-Infinity",
    ]


def test_json_decodes_strictly_into_any_json_value() -> None:
    assert decoded_json(TABLE, schema=dict[str, JsonValue]) == A_IS_ONE
    assert message(decoded_json('{"a": "1"}', schema=dict[str, int])) == (
        "Invalid JSON for dict (1 validation error)"
    )


def test_a_refusal_names_the_declared_fields_it_failed_and_counts_errors() -> (
    None
):
    assert message(decoded_json('{"a": "1", "b": "2"}', schema=Pair)) == (
        "Invalid JSON for Pair in a, b (2 validation errors)"
    )
    assert message(decoded_json(TABLE, schema=Pair)) == (
        "Invalid JSON for Pair in b (1 validation error)"
    )
    assert message(validated(1, schema=Pair)) == (
        "Invalid data for Pair (1 validation error)"
    )


def test_a_recoverable_field_reads_as_none_when_invalid() -> None:
    assert decoded_toml(
        'path = 1\nnames = ["a"]\nother = 2', schema=Entry
    ) == Ok(FrozenOrderedDict.of({"path": None, "names": ["a"], "other": 2}))
    assert decoded_toml('path = "a.py"', schema=Entry) == Ok(
        FrozenOrderedDict.of({"path": "a.py"})
    )


def test_a_malformed_value_names_its_origin() -> None:
    assert Malformed(message="Invalid JSON").at("a.json") == Malformed(
        message="a.json: Invalid JSON"
    )


def test_a_closed_record_rejects_an_undeclared_key() -> None:
    assert message(
        decoded_json('{"name": "a", "extra": 1}', schema=Closed)
    ) == ("Invalid JSON for Closed (1 validation error)")


def test_a_closed_record_accepts_its_declared_keys() -> None:
    assert decoded_json('{"name": "a"}', schema=Closed) == Ok(Closed(name="a"))


BUILT: Final = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)


def test_json_toml_and_a_mapping_decode_the_same_record() -> None:
    expected = Ok(Tool(version=1, owner=Closed(name="a"), built=BUILT))
    assert (
        decoded_json(
            '{"version": 1, "owner": {"name": "a"}, "built": "2026-12-11T09:30Z"}',
            schema=Tool,
        )
        == expected
    )
    assert (
        decoded_toml(
            'version = 1\nowner = { name = "a" }\nbuilt = 2026-12-11T09:30:00Z',
            schema=Tool,
        )
        == expected
    )
    tool = value(
        validated(
            {"version": 1, "owner": {"name": "a"}, "built": BUILT}, schema=Tool
        )
    )
    assert Ok(tool) == expected
    assert (tool.version, tool.owner.name, tool.built) == (1, "a", BUILT)


def test_a_mapping_decodes_into_a_record_strictly() -> None:
    assert message(
        validated(
            {"version": "1", "owner": {"name": "a"}, "built": BUILT},
            schema=Tool,
        )
    ) == ("Invalid data for Tool in version (1 validation error)")


def test_data_that_does_not_serialise_is_malformed() -> None:
    assert message(validated({"a": object()}, schema=dict[str, int])) == (
        "Invalid data for dict"
    )


def test_a_frozen_mapping_validates_as_a_mapping() -> None:
    assert (
        validated(FrozenOrderedDict.of({"a": 1}), schema=Mapping[str, int])
        == A_IS_ONE
    )


def test_a_frozen_list_field_decodes_from_toml_and_json() -> None:
    expected = Ok(Scores(points=FrozenList((1, 2))))
    toml = decoded_toml("points = [1, 2]", schema=Scores)
    json = decoded_json('{"points": [1, 2]}', schema=Scores)
    assert (toml, json) == (expected, expected)
    assert type(value(toml).points) is type(value(json).points) is FrozenList
