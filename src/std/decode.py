import re
from functools import cache, partial
from tomllib import TOMLDecodeError, loads
from typing import Annotated, Final, TypeIs, final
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
from pydantic_core import PydanticSerializationError, to_json

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.record import record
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


def _leading(location: object) -> object:
    return next(iter(location), None) if _is_sequence(location) else None


@final
@record
class _Refused:
    origin: str
    name: str
    count: int


def _refusal_message(
    refused: _Refused, *, fields: object, locations: Sequence[object]
) -> str:
    present = (
        fields if _is_mapping(fields) else FrozenOrderedDict[object, object]()
    )
    named_fields = FrozenOrderedSet(
        field
        for location in locations
        if isinstance(field := _leading(location), str) and field in present
    )
    location = f" in {', '.join(named_fields)}" if named_fields else ""
    noun = "error" if refused.count == 1 else "errors"
    return (
        f"Invalid {refused.origin} for {refused.name}{location}"
        f" ({refused.count} validation {noun})"
    )


@cache
def _adapter[T](schema: type[T]) -> Result[TypeAdapter[T], Malformed]:
    try:
        compiled = TypeAdapter(schema)
    except PydanticUserError as error:
        return Err(
            Malformed(
                message=f"The schema for {schema.__name__} doesn't compile: {error}"
            )
        )
    if _allows_untyped(compiled.core_schema):
        return Err(
            Malformed(
                message=f"The schema for {schema.__name__} allows untyped values"
            )
        )
    return Ok(compiled)


def _validation_message[T](
    origin: str, *, schema: type[T], error: ValidationError
) -> str:
    details = error.errors(
        include_context=False, include_input=False, include_url=False
    )
    return _refusal_message(
        _Refused(
            origin=origin, name=schema.__name__, count=error.error_count()
        ),
        fields=getattr(schema, "__annotations__", None),
        locations=FrozenList(detail.get("loc") for detail in details),
    )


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
    return _adapter(schema) >> partial(
        _validated_by, value=value, schema=schema
    )


def _validated_by[T](
    adapter: TypeAdapter[T], *, value: object, schema: type[T]
) -> Result[T, Malformed]:
    try:
        _ = adapter.validate_json(
            to_json(value, inf_nan_mode="constants", fallback=_plain),
            strict=True,
        )
        return Ok(adapter.validate_python(value))
    except PydanticSerializationError:
        return Err(Malformed(message=f"Invalid data for {schema.__name__}"))
    except ValidationError as error:
        return Err(
            Malformed(
                message=_validation_message("data", schema=schema, error=error)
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
    return validated(contents, schema=schema)
