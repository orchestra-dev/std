import re
from functools import cache, partial
from tomllib import TOMLDecodeError, loads
from typing import (
    Annotated,
    Final,
    Never,
    TypeIs,
    final,
    get_args,
    get_origin,
)
lazy from collections.abc import Callable, Mapping, Sequence

import typing_extensions
from pydantic import (
    BeforeValidator,
    Field,
    PydanticUserError,
    TypeAdapter,
    ValidationError,
)
from pydantic_core import (
    ErrorDetails,
    PydanticSerializationError,
    SchemaError,
    SchemaValidator,
    to_json,
)
from pydantic_core.core_schema import CoreSchema
from tomli_w import dumps

from std.collections import FrozenOrderedDict
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import Malformed

_JSON_STRING: Final = r'"(?:\\.|[^"\\])*"'
_NON_JSON_NUMBER: Final = re.compile(
    rf"{_JSON_STRING}|(?P<number>NaN|-?Infinity)"
)


def _invalid_value(_: object) -> None:
    return None


type Recoverable[T] = Annotated[
    T | Annotated[None, BeforeValidator(_invalid_value)],
    Field(union_mode="left_to_right"),
]


def is_mapping(value: object) -> TypeIs[Mapping[object, object]]:
    return isinstance(value, Mapping)


def _is_sequence(value: object) -> TypeIs[Sequence[object]]:
    return isinstance(value, list | tuple)


def _plain(value: object) -> object:
    return dict(value) if is_mapping(value) else value


def _allows_untyped(value: object) -> bool:
    if is_mapping(value):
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


def schema_name(schema: object) -> str:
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


def validation_message(
    origin: str, *, schema: object, error: ValidationError
) -> str:
    details = error.errors(
        include_context=False, include_input=False, include_url=False
    )
    listed = "; ".join(map(_refusal, details[:_LISTED]))
    rest = len(details) - _LISTED
    more = f"; and {rest} more" if rest > 0 else ""
    return f"Invalid {origin} for {schema_name(schema)}: {listed}{more}"


_NUMBERS: Final = (int, bool, float)
_UNEQUAL: Final = sentinel("_UNEQUAL")


def _exact(value: object, *, expected: Sequence[object]) -> object:
    numeric = type(value) in _NUMBERS
    unmatched = not any(
        type(member) is type(value) and member == value for member in expected
    )
    return _UNEQUAL if numeric and unmatched else value


def exact_literals(value: object) -> object:
    if is_mapping(value):
        rebuilt = {key: exact_literals(item) for key, item in value.items()}
        expected = value.get("expected")
        if value.get("type") == "literal" and _is_sequence(expected):
            definition = {"ref": rebuilt.pop("ref")} if "ref" in rebuilt else {}
            return {
                **definition,
                "type": "function-before",
                "function": {
                    "type": "no-info",
                    "function": partial(_exact, expected=expected),
                },
                "schema": rebuilt,
            }
        return rebuilt
    if _is_sequence(value):
        members = map(exact_literals, value)
        return list(members) if isinstance(value, list) else tuple(members)
    return value


def is_core_schema(value: object) -> TypeIs[CoreSchema]:
    return is_mapping(value) and "type" in value


@final
@stateful
class _Decoder[T]:
    exact: SchemaValidator
    typed: TypeAdapter[T]
    serialized: Callable[[T], object]
    serialized_without_none: Callable[[T], object]


def _uses_representation(value: object) -> bool:
    if is_mapping(value):
        metadata = value.get("metadata")
        return (
            is_mapping(metadata) and "std_representation" in metadata
        ) or any(map(_uses_representation, value.values()))
    return _is_sequence(value) and any(map(_uses_representation, value))


@cache
def adapter[T](
    schema: typing_extensions.TypeForm[T],
    *,
    representations: bool = False,
) -> Result[_Decoder[T], Malformed]:
    try:
        typed = TypeAdapter[T](schema)
        exact = exact_literals(typed.core_schema)
        decoder = _Decoder(
            exact=SchemaValidator(
                exact if is_core_schema(exact) else typed.core_schema
            ),
            typed=typed,
            serialized=partial(
                typed.serializer.to_python, by_alias=True, warnings="error"
            ),
            serialized_without_none=partial(
                typed.serializer.to_python,
                by_alias=True,
                exclude_none=True,
                warnings="error",
            ),
        )
    except (PydanticUserError, SchemaError, RuntimeError) as error:
        return Err(
            Malformed(
                message=f"The schema for {schema_name(schema)} doesn't compile: {error}"
            )
        )
    if not representations and _uses_representation(typed.core_schema):
        return Err(Malformed(message="Text representations require std.codec"))
    if _allows_untyped(typed.core_schema):
        return Err(
            Malformed(
                message=f"The schema for {schema_name(schema)} allows untyped values"
            )
        )
    return Ok(decoder)


def has_non_json_number(text: str) -> bool:
    return any(
        match.lastgroup == "number" for match in _NON_JSON_NUMBER.finditer(text)
    )


def decoded_json[T](
    text: str | bytes, schema: typing_extensions.TypeForm[T], /
) -> Result[T, Malformed]:
    return _utf8(text) >> partial(_decoded_json_text, schema=schema)


def _decoded_json_text[T](
    text: str, *, schema: typing_extensions.TypeForm[T]
) -> Result[T, Malformed]:
    if has_non_json_number(text):
        return Err(Malformed(message="Invalid JSON number literal"))
    return adapter(schema) >> partial(_json_decoded, text=text, schema=schema)


def _json_decoded[T](
    decoder: _Decoder[T], *, text: str, schema: typing_extensions.TypeForm[T]
) -> Result[T, Malformed]:
    try:
        decoder.exact.validate_json(text, strict=True)
        return Ok(decoder.typed.validate_json(text, strict=True))
    except ValidationError as error:
        return Err(
            Malformed(
                message=validation_message("JSON", schema=schema, error=error)
            )
        )


def validated[T](
    value: object, schema: typing_extensions.TypeForm[T], /
) -> Result[T, Malformed]:
    return _validated(value, schema=schema, origin="data")


def _validated[T](
    value: object, *, schema: typing_extensions.TypeForm[T], origin: str
) -> Result[T, Malformed]:
    return adapter(schema) >> partial(
        _validated_by, value=value, schema=schema, origin=origin
    )


def _validated_by[T](
    decoder: _Decoder[T],
    *,
    value: object,
    schema: typing_extensions.TypeForm[T],
    origin: str,
) -> Result[T, Malformed]:
    try:
        decoder.exact.validate_json(
            to_json(value, inf_nan_mode="constants", fallback=_plain),
            strict=True,
        )
        return Ok(decoder.typed.validate_python(value))
    except PydanticSerializationError:
        return Err(
            Malformed(message=f"Invalid {origin} for {schema_name(schema)}")
        )
    except ValidationError as error:
        return Err(
            Malformed(
                message=validation_message(origin, schema=schema, error=error)
            )
        )


def decoded_toml[T](
    text: str | bytes, schema: typing_extensions.TypeForm[T], /
) -> Result[T, Malformed]:
    return _utf8(text) >> partial(_toml_decoded, schema=schema)


def _utf8(text: str | bytes) -> Result[str, Malformed]:
    if isinstance(text, str):
        return Ok(text)
    try:
        return Ok(text.decode())
    except UnicodeDecodeError as error:
        return Err(Malformed(message=f"Invalid UTF-8 at byte {error.start}"))


def _toml_decoded[T](
    text: str, *, schema: typing_extensions.TypeForm[T]
) -> Result[T, Malformed]:
    try:
        contents: object = loads(text)
    except TOMLDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid TOML at line {error.lineno}, column {error.colno}"
            )
        )
    return _validated(contents, schema=schema, origin="TOML")


def _is_table(value: object) -> TypeIs[Mapping[str, object]]:
    return is_mapping(value) and all(isinstance(key, str) for key in value)


def _unlike(schema: object) -> Err[Malformed, Never]:
    return Err(Malformed(message=f"Invalid data for {schema_name(schema)}"))


def encoded_json[T](
    value: T, /, *, schema: typing_extensions.TypeForm[T] | None = None
) -> Result[str, Malformed]:
    declared = schema if schema is not None else type(value)
    return adapter(declared) >> partial(
        _json_encoded, value=value, schema=declared
    )


def _json_encoded[T](
    decoder: _Decoder[T], *, value: T, schema: typing_extensions.TypeForm[T]
) -> Result[str, Malformed]:
    try:
        text = to_json(
            decoder.serialized(value), inf_nan_mode="constants"
        ).decode()
    except PydanticSerializationError:
        return _unlike(schema)
    if has_non_json_number(text):
        return Err(
            Malformed(message=f"Invalid JSON number in {schema_name(schema)}")
        )
    return Ok(text)


def encoded_toml[T](
    value: T, /, *, schema: typing_extensions.TypeForm[T] | None = None
) -> Result[str, Malformed]:
    declared = schema if schema is not None else type(value)
    return adapter(declared) >> partial(
        _toml_encoded, value=value, schema=declared
    )


def _toml_encoded[T](
    decoder: _Decoder[T], *, value: T, schema: typing_extensions.TypeForm[T]
) -> Result[str, Malformed]:
    try:
        return toml_text(decoder.serialized_without_none(value), schema=schema)
    except PydanticSerializationError:
        return _unlike(schema)


def toml_text(contents: object, *, schema: object) -> Result[str, Malformed]:
    refused = Err(
        Malformed(message=f"Invalid TOML value in {schema_name(schema)}")
    )
    if not _is_table(contents):
        return refused
    try:
        return Ok(dumps(contents))
    except TypeError, ValueError:
        return refused
