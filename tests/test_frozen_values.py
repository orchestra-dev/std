from datetime import UTC, date, datetime, time
from typing import assert_type

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import decoded_json, decoded_toml
from std.result import Ok
from std.schema import FrozenJsonValue, FrozenTomlValue, JsonValue, TomlValue


def test_json_decodes_nested_objects_and_arrays_as_frozen_values() -> None:
    text = '{"rows":[{"values":[true,1,1.5,"1",null]}]}'
    decoded = decoded_json(text, FrozenOrderedDict[str, FrozenJsonValue])
    assert decoded_json(text, dict[str, JsonValue]) == Ok({
        "rows": [{"values": [True, 1, 1.5, "1", None]}]
    })
    assert isinstance(decoded, Ok)
    assert type(decoded.value) is FrozenOrderedDict
    rows = assert_type(decoded.value.get("rows"), FrozenJsonValue)
    assert isinstance(rows, FrozenList)
    (row,) = rows
    assert isinstance(row, FrozenOrderedDict)
    values = row.get("values")
    assert isinstance(values, FrozenList)
    assert values == (True, 1, 1.5, "1", None)
    assert tuple(map(type, values)) == (bool, int, float, str, type(None))


def test_toml_decodes_nested_tables_and_arrays_as_frozen_values() -> None:
    text = """[[rows]]
values = [true, 1, 1.5, "1", 2026-12-15, 12:00:00, 2026-12-15T12:00:00Z]
"""
    decoded = decoded_toml(text, FrozenOrderedDict[str, FrozenTomlValue])
    assert isinstance(decoded, Ok)
    assert type(decoded.value) is FrozenOrderedDict
    rows = assert_type(decoded.value.get("rows"), FrozenTomlValue | None)
    assert isinstance(rows, FrozenList)
    (row,) = rows
    assert isinstance(row, FrozenOrderedDict)
    values = row.get("values")
    assert isinstance(values, FrozenList)
    assert values == (
        True,
        1,
        1.5,
        "1",
        date(2026, 12, 15),
        time(12),
        datetime(2026, 12, 15, 12, tzinfo=UTC),
    )
    assert tuple(map(type, values)) == (
        bool,
        int,
        float,
        str,
        date,
        time,
        datetime,
    )
    assert decoded_toml(text, dict[str, TomlValue]) == Ok({
        "rows": [{"values": list(values)}]
    })
