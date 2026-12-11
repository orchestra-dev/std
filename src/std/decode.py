import re
from copy import deepcopy
from functools import cache
from tomllib import TOMLDecodeError, loads
from typing import Annotated, Final, Protocol, TypeIs, final
lazy from collections.abc import Mapping, MutableMapping, Sequence

from pydantic import (
    BeforeValidator,
    ConfigDict,
    Field,
    PydanticUserError,
    TypeAdapter,
    ValidationError,
    with_config,
)
from pydantic_core import CoreConfig, SchemaValidator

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


class _Decode(Protocol):
    def __call__[T](
        self, text: str, *, schema: type[T]
    ) -> Result[T, Malformed]: ...


def _is_mapping(value: object) -> TypeIs[Mapping[object, object]]:
    return isinstance(value, Mapping)


def _is_sequence(value: object) -> TypeIs[Sequence[object]]:
    return isinstance(value, list | tuple)


def _is_table(value: object) -> TypeIs[MutableMapping[object, object]]:
    return isinstance(value, MutableMapping)


def _accept_mappings_as_records(node: object) -> None:
    if _is_table(node):
        if node.get("type") == "dataclass":
            node["strict"] = False
        elif "strict" in node:
            node["strict"] = True
        if _is_table(config := node.get("config")):
            config["strict"] = True
        for child in node.values():
            _accept_mappings_as_records(child)
    elif _is_sequence(node):
        for child in node:
            _accept_mappings_as_records(child)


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
            error=Malformed(
                message=f"The schema for {schema.__name__} doesn't compile: {error}"
            )
        )
    if _allows_untyped(compiled.core_schema):
        return Err(
            error=Malformed(
                message=f"The schema for {schema.__name__} allows untyped values"
            )
        )
    return Ok(value=compiled)


@cache
def _mapping_validator[T](compiled: TypeAdapter[T]) -> SchemaValidator:
    schema = deepcopy(compiled.core_schema)
    _accept_mappings_as_records(schema)
    return SchemaValidator(schema, CoreConfig(strict=True))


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


def decode_json[T](text: str, *, schema: type[T]) -> Result[T, Malformed]:
    if any(
        match.lastgroup == "number" for match in _NON_JSON_NUMBER.finditer(text)
    ):
        return Err(error=Malformed(message="Invalid JSON number literal"))
    adapter: Result[TypeAdapter[T], Malformed] = _adapter(schema)
    if isinstance(adapter, Err):
        return adapter
    try:
        return Ok(value=adapter.value.validate_json(text, strict=True))
    except ValidationError as error:
        return Err(
            error=Malformed(
                message=_validation_message("JSON", schema=schema, error=error)
            )
        )


def validate[T](value: object, *, schema: type[T]) -> Result[T, Malformed]:
    adapter: Result[TypeAdapter[T], Malformed] = _adapter(schema)
    if isinstance(adapter, Err):
        return adapter
    try:
        records = _mapping_validator(adapter.value)
        return Ok(
            value=adapter.value.validate_python(
                records.validate_python(value), strict=True
            )
        )
    except ValidationError as error:
        return Err(
            error=Malformed(
                message=_validation_message("data", schema=schema, error=error)
            )
        )


def decode_toml[T](text: str, *, schema: type[T]) -> Result[T, Malformed]:
    try:
        contents: object = loads(text)
    except TOMLDecodeError as error:
        return Err(
            error=Malformed(
                message=f"Invalid TOML at line {error.lineno}, column {error.colno}"
            )
        )
    return validate(contents, schema=schema)


def optional[T](
    decode: _Decode, *, text: str | None, schema: type[T]
) -> Result[T, Malformed] | None:
    return decode(text, schema=schema) if text is not None else None
