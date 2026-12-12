import re
from functools import cache, partial
from tomllib import TOMLDecodeError, loads
from typing import Annotated, Final, TypeIs, get_args, get_origin
lazy from collections.abc import Mapping, Sequence

from pydantic import (
    BeforeValidator,
    ConfigDict,
    Field,
    PydanticUserError,
    TypeAdapter,
    ValidationError,
    with_config,
)
from pydantic_core import ErrorDetails, PydanticSerializationError, to_json

from std.collections import FrozenOrderedDict
from std.result import Err, Ok, Result
from std.schema import Malformed

_JSON_STRING: Final = r'"(?:\\.|[^"\\])*"'
_NON_JSON_NUMBER: Final = re.compile(
    rf"{_JSON_STRING}|(?P<number>NaN|-?Infinity)"
)

closed_record: Final = with_config(ConfigDict(extra="forbid"))


def _invalid_value(_: object) -> None:
    return None


type Recoverable[T] = Annotated[
    T | Annotated[None, BeforeValidator(_invalid_value)],
    Field(union_mode="left_to_right"),
]


def _is_mapping(value: object) -> TypeIs[Mapping[object, object]]:
    return isinstance(value, Mapping)


def _is_sequence(value: object) -> TypeIs[Sequence[object]]:
    return isinstance(value, list | tuple)


def _plain(value: object) -> object:
    return dict(value) if _is_mapping(value) else value


def _allows_untyped(value: object) -> bool:
    if _is_mapping(value):
        added_fields_are_untyped = (
            value.get("extra_behavior") == "allow"
            and value.get("extras_schema") is None
        )
        return (
            value.get("type") == "any"
            or added_fields_are_untyped
            or any(map(_allows_untyped, value.values()))
        )
    return _is_sequence(value) and any(map(_allows_untyped, value))


def _schema_name(schema: object) -> str:
    underlying, *_ = (
        get_args(schema) if get_origin(schema) is Annotated else (schema,)
    )
    return getattr(underlying, "__name__", None) or str(underlying)


def _path(location: Sequence[int | str]) -> str:
    return "".join(
        f"[{part}]" if isinstance(part, int) else f".{part}"
        for part in location
    ).removeprefix(".")


_KINDS: Final = FrozenOrderedDict.of({
    "missing": "missing",
    "extra_forbidden": "unknown field",
    "unexpected_keyword_argument": "unknown field",
    "value_error": "invalid value",
    "assertion_error": "invalid value",
})


def _kind(kind: str, *, message: str) -> str:
    described = (
        f"expected {message.removeprefix('Input should be ')}"
        if message.startswith("Input should be ")
        else message[:1].lower() + message[1:]
    )
    return _KINDS.get(kind, described)


def _refusal(detail: ErrorDetails) -> str:
    path = _path(detail.get("loc"))
    described = _kind(detail.get("type"), message=detail.get("msg"))
    return f"{path}: {described}" if path else described


_LISTED: Final = 10


def _validation_message(
    origin: str, *, schema: object, error: ValidationError
) -> str:
    details = error.errors(
        include_context=False, include_input=False, include_url=False
    )
    listed = "; ".join(map(_refusal, details[:_LISTED]))
    rest = len(details) - _LISTED
    more = f"; and {rest} more" if rest > 0 else ""
    return f"Invalid {origin} for {_schema_name(schema)}: {listed}{more}"


@cache
def _adapter[T](schema: type[T]) -> Result[TypeAdapter[T], Malformed]:
    try:
        compiled = TypeAdapter(schema)
    except PydanticUserError as error:
        return Err(
            Malformed(
                message=f"The schema for {_schema_name(schema)} doesn't compile: {error}"
            )
        )
    if _allows_untyped(compiled.core_schema):
        return Err(
            Malformed(
                message=f"The schema for {_schema_name(schema)} allows untyped values"
            )
        )
    return Ok(compiled)


def decoded_json[T](text: str, *, schema: type[T]) -> Result[T, Malformed]:
    if any(
        match.lastgroup == "number" for match in _NON_JSON_NUMBER.finditer(text)
    ):
        return Err(Malformed(message="Invalid JSON number literal"))
    return _adapter(schema) >> partial(_json_decoded, text=text, schema=schema)


def _json_decoded[T](
    adapter: TypeAdapter[T], *, text: str, schema: type[T]
) -> Result[T, Malformed]:
    try:
        return Ok(adapter.validate_json(text, strict=True))
    except ValidationError as error:
        return Err(
            Malformed(
                message=_validation_message("JSON", schema=schema, error=error)
            )
        )


def validated[T](value: object, *, schema: type[T]) -> Result[T, Malformed]:
    return _validated(value, schema=schema, origin="data")


def _validated[T](
    value: object, *, schema: type[T], origin: str
) -> Result[T, Malformed]:
    return _adapter(schema) >> partial(
        _validated_by, value=value, schema=schema, origin=origin
    )


def _validated_by[T](
    adapter: TypeAdapter[T], *, value: object, schema: type[T], origin: str
) -> Result[T, Malformed]:
    try:
        _ = adapter.validate_json(
            to_json(value, inf_nan_mode="constants", fallback=_plain),
            strict=True,
        )
        return Ok(adapter.validate_python(value))
    except PydanticSerializationError:
        return Err(
            Malformed(message=f"Invalid {origin} for {_schema_name(schema)}")
        )
    except ValidationError as error:
        return Err(
            Malformed(
                message=_validation_message(origin, schema=schema, error=error)
            )
        )


def decoded_toml[T](text: str, *, schema: type[T]) -> Result[T, Malformed]:
    try:
        contents: object = loads(text)
    except TOMLDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid TOML at line {error.lineno}, column {error.colno}"
            )
        )
    return _validated(contents, schema=schema, origin="TOML")
