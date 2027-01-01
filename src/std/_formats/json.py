from collections.abc import Mapping, Sequence
from json import JSONDecodeError, dumps, loads
from math import isfinite
from typing import Final, Never, cast

from std._formats._values import JsonValue, is_json_value, is_unicode
from std.result import Err, Ok, Result
from std.schema import Malformed

type Value = JsonValue

_ESCAPE: Final = "\\u"


def _container(value: object, /) -> object:
    match value:
        case Mapping():
            return dict(cast("Mapping[object, object]", value))
        case Sequence():
            return tuple(value)
        case _:
            message = "Expected a JSON value"
            raise TypeError(message)


def _finite_float(token: str, /) -> float:
    number = float(token)
    if not isfinite(number):
        message = "JSON number exceeds the finite float range"
        raise ValueError(message)
    return number


def _invalid_constant(_: str, /) -> Never:
    message = "Invalid JSON number literal"
    raise ValueError(message)


def accepted(value: Value, /) -> Result[str, Malformed]:
    try:
        return Ok(
            dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                default=_container,
            )
        )
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))


def encode(value: Value, /) -> Result[str, Malformed]:
    try:
        if not is_json_value(cast("object", value)):
            return Err(
                Malformed(message="Expected a JSON value with finite numbers")
            )
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))
    return accepted(value)


def decode(text: str, /) -> Result[Value, Malformed]:
    try:
        if not is_unicode(text):
            return Err(Malformed(message="Invalid JSON string"))
        parsed = cast(
            "object",
            loads(
                text,
                parse_float=_finite_float,
                parse_constant=_invalid_constant,
            ),
        )
        if _ESCAPE in text and not is_json_value(parsed):
            return Err(Malformed(message="Invalid JSON string"))
        return Ok(cast("Value", parsed))
    except JSONDecodeError as error:
        return Err(
            Malformed(message=f"Invalid JSON for Value: invalid JSON: {error}")
        )
    except (TypeError, ValueError, RecursionError) as error:
        return Err(Malformed(message=str(error)))
