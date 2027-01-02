from collections.abc import Mapping, Sequence
from tomllib import TOMLDecodeError, loads
from typing import cast

lazy from tomli_w import dumps

from std._formats._values import TomlTable, TomlValue, is_toml_table, is_unicode
from std.result import Err, Ok, Result
from std.schema import Malformed

type Value = TomlValue
type Table = TomlTable


def _serialized(value: Value, /) -> object:
    match value:
        case str():
            return value
        case Mapping():
            return _table(value)
        case Sequence():
            return tuple(map(_serialized, value))
        case _:
            return value


def _table(value: Table, /) -> Mapping[str, object]:
    return {key: _serialized(item) for key, item in value.items()}


def accepted(value: Table, /) -> Result[str, Malformed]:
    try:
        table = _table(value)
        return Ok(dumps(table))
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))


def encode(value: Table, /) -> Result[str, Malformed]:
    try:
        if not is_toml_table(cast("object", value)):
            return Err(Malformed(message="Expected a TOML table"))
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))
    return accepted(value)


def decode(text: str, /) -> Result[Table, Malformed]:
    try:
        if not is_unicode(text):
            return Err(Malformed(message="Invalid TOML string"))
        loaded = loads(text)
        return Ok(cast("Table", loaded))
    except TOMLDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid TOML at line {error.lineno}, column {error.colno}"
            )
        )
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))
