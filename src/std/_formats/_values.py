import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta
from math import isfinite
from typing import Final, TypeIs, cast

type JsonValue = (
    bool
    | int
    | float
    | str
    | Sequence[JsonValue]
    | Mapping[str, JsonValue]
    | None
)
type TomlValue = (
    bool
    | int
    | float
    | str
    | date
    | datetime
    | time
    | Sequence[TomlValue]
    | TomlTable
)
type TomlTable = Mapping[str, TomlValue]


_SURROGATE: Final = re.compile(r"[\ud800-\udfff]")
_ZERO: Final = timedelta(0)
_MINUTE: Final = timedelta(minutes=1)


def is_unicode(text: str, /) -> bool:
    return text.isascii() or _SURROGATE.search(text) is None


def is_json_value(value: object, /) -> TypeIs[JsonValue]:
    match value:
        case str():
            return is_unicode(value)
        case None | bool() | int():
            return True
        case float():
            return isfinite(value)
        case Mapping():
            fields = cast("Mapping[object, object]", value)
            return all(
                isinstance(key, str) and is_unicode(key) and is_json_value(item)
                for key, item in fields.items()
            )
        case Sequence() if not isinstance(
            value, (bytes, bytearray, memoryview)
        ):
            return all(map(is_json_value, value))
        case _:
            return False


def is_toml_table(value: object, /) -> TypeIs[TomlTable]:
    match value:
        case Mapping():
            fields = cast("Mapping[object, object]", value)
            return all(
                isinstance(key, str)
                and is_unicode(key)
                and _is_toml_value(item)
                for key, item in fields.items()
            )
        case _:
            return False


def _is_toml_value(value: object, /) -> TypeIs[TomlValue]:
    match value:
        case str():
            return is_unicode(value)
        case datetime():
            offset = value.utcoffset()
            return offset is None or offset % _MINUTE == _ZERO
        case time():
            return value.utcoffset() is None
        case bool() | int() | float() | date():
            return True
        case Sequence() if not isinstance(
            value, (bytes, bytearray, memoryview)
        ):
            return all(map(_is_toml_value, value))
        case _:
            return is_toml_table(value)
