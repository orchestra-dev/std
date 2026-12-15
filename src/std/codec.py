from enum import Enum, auto
from functools import cache, partial
from tomllib import TOMLDecodeError, loads
from typing import Final, LiteralString, TypeForm, TypeIs, cast, final
lazy from collections.abc import Callable, Mapping, Sequence

import typing_extensions
from pydantic import ValidationError
from pydantic_core import (
    PydanticCustomError,
    PydanticSerializationError,
    SchemaError,
    SchemaSerializer,
    SchemaValidator,
    core_schema,
    to_json,
)
from pydantic_core.core_schema import CoreSchema
lazy from pydantic_core.core_schema import (
    DataclassSchema,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    ValidatorFunctionWrapHandler,
)

from std import _decode
from std._decode import (
    adapter,
    exact_literals,
    has_non_json_number,
    is_core_schema,
    is_mapping,
    schema_name,
    toml_text,
    validation_message,
)
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import (
    JsonText,
    JsonValue,
    Malformed,
    TextForm,
    TextRepresentable,
)

type Recoverable[T] = _decode.Recoverable[T]
validated: Final = _decode.validated

_TAG: Final = "$type"
_WIRE_SCALARS: Final = frozenset((
    "datetime",
    "date",
    "time",
    "timedelta",
    "enum",
    "uuid",
    "bytes",
))


class _WriteMode(Enum):
    TAGGED = auto()
    PLAIN = auto()
    TOML = auto()


def _invalid(
    message: LiteralString,
    *,
    kind: LiteralString,
    context: Mapping[str, object] | None = None,
) -> ValueError:
    try:
        return PydanticCustomError(
            kind, message, dict(context) if context is not None else None
        )
    except TypeError as error:
        return ValueError(str(error))


def decode_text(
    raw: bytes, /, *, encoding: str = "utf-8"
) -> Result[str, Malformed]:
    try:
        return Ok(raw.decode(encoding))
    except UnicodeDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid {encoding.upper()} at byte {error.start}"
            )
        )
    except LookupError as error:
        return Err(Malformed(message=str(error)))


def decode_json(text: str, /) -> Result[JsonValue, Malformed]:
    if has_non_json_number(text):
        return Err(Malformed(message="Invalid JSON number literal"))
    try:
        parsed = cast(
            "JsonValue",
            _codec(JsonValue).validator.validate_json(text, strict=True),
        )
    except ValidationError as error:
        return Err(
            Malformed(
                message=validation_message(
                    "JSON", schema=JsonValue, error=error
                )
            )
        )
    return _finite_json(parsed)


def _finite_json(value: JsonValue) -> Result[JsonValue, Malformed]:
    try:
        if has_non_json_number(_json_bytes(value).decode()):
            return Err(
                Malformed(message="JSON number exceeds the finite float range")
            )
    except ValueError as error:
        return Err(Malformed(message=str(error)))
    return Ok(value)


def _json_bytes(value: object, /) -> bytes:
    try:
        return to_json(
            value, fallback=_json_container, inf_nan_mode="constants"
        )
    except PydanticSerializationError as error:
        message = "{message}"
        raise _invalid(
            message, kind="json_value", context={"message": str(error)}
        ) from error


def _json_container(value: object, /) -> object:
    if is_mapping(value):
        return dict(value)
    if _is_sequence(value):
        return list(value)
    message = "unsupported JSON value"
    raise _invalid(message, kind="json_value")


def _is_sequence(value: object) -> TypeIs[Sequence[object]]:
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray, memoryview)
    )


def _read_embedded(text: str, /, *, target: TypeForm[object]) -> object:
    match found := decode_json(text):
        case Ok(value):
            return _validated(value, target)
        case _:
            error = found.error
            message = "{message}"
            raise _invalid(
                message, kind="json_text", context={"message": error.message}
            )


def _write_embedded(
    value: object,
    info: SerializationInfo,
    /,
    *,
    target: TypeForm[object],
) -> str:
    return _dump_json(
        value, target=target, preserve_type=info.context is not _WriteMode.PLAIN
    )


def _read_text(
    text: str, /, *, target: type[TextRepresentable]
) -> TextRepresentable:
    match found := target.from_text(text):
        case Ok(value):
            return value
        case _:
            error = found.error
            message = "{message}"
            raise _invalid(
                message, kind="text_form", context={"message": str(error)}
            )


@final
@stateful
class _FieldForm:
    read: Callable[[str], object]
    write: Callable[[object, SerializationInfo], str]


def _write_text(value: object, _info: SerializationInfo, /) -> str:
    return cast("TextRepresentable", value).to_text()


def _field_form(kind: object, target: object, /) -> _FieldForm:
    match kind:
        case found if found is JsonText:
            declared = cast("TypeForm[object]", target)
            return _FieldForm(
                read=partial(_read_embedded, target=declared),
                write=partial(_write_embedded, target=declared),
            )
        case found if found is TextForm:
            textual = cast("type[TextRepresentable]", target)
            return _FieldForm(
                read=partial(_read_text, target=textual), write=_write_text
            )
        case _:
            message = "unknown field representation"
            raise _invalid(message, kind="representation")


def _representation(
    kind: object, target: object, *, ref: str | None
) -> CoreSchema:
    form = _field_form(kind, target)
    try:
        return core_schema.no_info_after_validator_function(
            form.read,
            core_schema.str_schema(strict=True),
            ref=ref,
            serialization=core_schema.plain_serializer_function_ser_schema(
                form.write, info_arg=True
            ),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _record_fields(value: object, /, *, identity: str) -> object:
    if not is_mapping(value):
        return value
    if _TAG not in value or value.get(_TAG) == identity:
        return {key: field for key, field in value.items() if key != _TAG}
    message = "expected record tag {tag}"
    raise _invalid(message, kind="record_tag", context={"tag": identity})


def _write_record(
    value: object,
    handler: SerializerFunctionWrapHandler,
    /,
    *,
    identity: str,
    preserve_type: bool,
) -> object:
    fields = cast("object", handler(value))
    if is_mapping(fields):
        if _TAG in fields:
            message = "field collides with $type"
            raise _invalid(message, kind="record_tag")
        return {_TAG: identity, **fields} if preserve_type else fields
    return fields


def _tag_record(
    value: object,
    handler: SerializerFunctionWrapHandler,
    /,
    *info: SerializationInfo,
    identity: str,
) -> object:
    return _write_record(
        value,
        handler,
        identity=identity,
        preserve_type=next(iter(info)).context is _WriteMode.TAGGED,
    )


def _record_schema(body: DataclassSchema) -> CoreSchema:
    try:
        identity = body.get("cls").__name__
        ref = body.get("ref")
        schema: DataclassSchema = {
            **cast("DataclassSchema", _without_ref(body)),
            "strict": False,
            "config": {**body.get("config", {}), "strict": True},
        }
        validation = core_schema.json_or_python_schema(
            json_schema=core_schema.chain_schema([
                core_schema.no_info_plain_validator_function(_json_bytes),
                core_schema.json_schema(schema),
            ]),
            python_schema=schema,
        )
        return core_schema.no_info_before_validator_function(
            partial(_record_fields, identity=identity),
            validation,
            ref=ref,
            serialization=core_schema.wrap_serializer_function_ser_schema(
                partial(_tag_record, identity=identity),
                schema=schema,
                info_arg=True,
            ),
        )
    except SchemaError as error:
        message = "{message}"
        raise _invalid(
            message, kind="codec_schema", context={"message": str(error)}
        ) from error


def _literal_fields(record: DataclassSchema) -> Mapping[str, Sequence[object]]:
    match record.get("schema"):
        case {"type": "dataclass-args", "fields": fields}:
            return {
                field.get("serialization_alias", field.get("name")): cast(
                    "Sequence[object]", schema.get("expected")
                )
                for field in fields
                if (schema := field.get("schema")).get("type") == "literal"
                and field.get("validation_alias", field.get("name"))
                == field.get("serialization_alias", field.get("name"))
            }
        case _:
            return {}


@final
@stateful
class _Discriminator:
    field: str
    choices: Mapping[tuple[type, object], type]


def _distinct_values(
    field: str, records: Sequence[DataclassSchema], /
) -> _Discriminator | None:
    choices = tuple(
        ((type(value), value), record.get("cls"))
        for record in records
        for value in _literal_fields(record).get(field, ())
        if isinstance(value, (str, int, float, bool))
    )
    types = {member for _, member in choices}
    if len(types) != len(records) or len(dict(choices)) != len(choices):
        return None
    return _Discriminator(field=field, choices=dict(choices))


def _discriminator(
    records: Sequence[DataclassSchema], /
) -> _Discriminator | None:
    match records:
        case (first, *_):
            return next(
                (
                    found
                    for field in _literal_fields(first)
                    if (found := _distinct_values(field, records)) is not None
                ),
                None,
            )
        case _:
            return None


def _candidates(
    value: Mapping[object, object], members: Sequence[type], /
) -> Sequence[type]:
    if _TAG not in value:
        return members
    identity = value.get(_TAG)
    return tuple(member for member in members if member.__name__ == identity)


def _discriminated(
    value: Mapping[object, object],
    *,
    discriminator: _Discriminator,
    candidates: Sequence[type],
) -> object:
    match value.get(discriminator.field):
        case (str() | int() | float()) as key:
            member = discriminator.choices.get((type(key), key))
            if member in candidates and member is not None:
                return _validated(value, member)
        case _:
            pass
    message = "unknown or missing {field}"
    raise _invalid(
        message, kind="record_variant", context={"field": discriminator.field}
    )


def _matched(value: object, candidates: Sequence[type], /) -> object:
    match _matches(value, candidates):
        case (only,):
            return only
        case ():
            message = "no matching record"
            raise _invalid(message, kind="record_variant")
        case _:
            message = "ambiguous record"
            raise _invalid(message, kind="record_variant")


def _matched_record(value: object, candidate: type, /) -> Result[object, None]:
    try:
        return Ok(_validated(value, candidate))
    except ValidationError:
        return Err(None)


def _matches(value: object, candidates: Sequence[type], /) -> Sequence[object]:
    return tuple(
        found.value
        for candidate in candidates
        if isinstance(found := _matched_record(value, candidate), Ok)
    )


def _read_union(
    value: object,
    /,
    *,
    members: Sequence[type],
    discriminator: _Discriminator | None,
) -> object:
    if type(value) in members:
        return value
    if is_mapping(value):
        candidates = _candidates(value, members)
        match candidates:
            case ():
                message = "unknown record identity"
                raise _invalid(message, kind="record_variant")
            case (only,):
                return _validated(value, only)
            case _ if discriminator is not None:
                return _discriminated(
                    value, discriminator=discriminator, candidates=candidates
                )
            case _:
                return _matched(value, candidates)
    message = "expected a record"
    raise _invalid(message, kind="record_variant")


def _write_union(
    value: object,
    info: SerializationInfo,
    /,
    *,
    members: Sequence[type],
    discriminator: _Discriminator | None,
) -> object:
    record = type(value)
    if record not in members:
        message = "unexpected record variant"
        raise _invalid(message, kind="record_variant")
    mode = (
        _WriteMode.PLAIN
        if info.context is _WriteMode.PLAIN
        else _WriteMode.TAGGED
    )
    fields = _serialized(
        value, target=record, mode=mode, exclude_none=info.exclude_none
    )
    if not is_mapping(fields):
        return fields
    if discriminator is not None:
        return {key: field for key, field in fields.items() if key != _TAG}
    if (
        info.context is not _WriteMode.PLAIN
        and sum(member.__name__ == record.__name__ for member in members) > 1
    ):
        _ = _read_union(fields, members=members, discriminator=discriminator)
    return fields


def _record_union(
    ref: str | None, records: Sequence[DataclassSchema]
) -> CoreSchema:
    try:
        members = tuple(record.get("cls") for record in records)
        discriminator = _discriminator(records)
        return core_schema.no_info_plain_validator_function(
            partial(_read_union, members=members, discriminator=discriminator),
            ref=ref,
            serialization=core_schema.plain_serializer_function_ser_schema(
                partial(
                    _write_union, members=members, discriminator=discriminator
                ),
                info_arg=True,
            ),
        )
    except SchemaError as error:
        message = "{message}"
        raise _invalid(
            message, kind="codec_schema", context={"message": str(error)}
        ) from error


def _candidate(
    choice: object, *, definitions: Mapping[str, DataclassSchema]
) -> DataclassSchema | None:
    match choice:
        case (object() as labeled, str()):
            return _candidate(labeled, definitions=definitions)
        case {"type": "definition-ref", "schema_ref": str(ref)}:
            return definitions.get(ref)
        case {"type": "dataclass"}:
            return cast("DataclassSchema", choice)
        case _:
            return None


def _records(
    choices: Sequence[object], *, definitions: Mapping[str, DataclassSchema]
) -> Sequence[DataclassSchema]:
    return tuple(
        record
        for choice in choices
        if (record := _candidate(choice, definitions=definitions)) is not None
    )


def _mixed_union(
    value: object,
    handler: ValidatorFunctionWrapHandler,
    /,
    *,
    members: Sequence[type],
) -> object:
    if is_mapping(value):
        candidates = _candidates(value, members)
        if _TAG in value and candidates:
            return (
                _matched(value, candidates)
                if len(candidates) != 1
                else _validated(value, next(iter(candidates)))
            )
        match _matches(value, candidates):
            case (only,):
                return only
            case (_, _, *_):
                message = "ambiguous record"
                raise _invalid(message, kind="record_variant")
            case _:
                pass
    return cast("object", handler(value))


def _mixed_schema(
    node: CoreSchema, *, records: Sequence[DataclassSchema]
) -> CoreSchema:
    try:
        members = tuple(record.get("cls") for record in records)
        return core_schema.no_info_wrap_validator_function(
            partial(_mixed_union, members=members),
            _without_ref(node),
            ref=node.get("ref"),
        )
    except SchemaError as error:
        message = "{message}"
        raise _invalid(
            message, kind="codec_schema", context={"message": str(error)}
        ) from error


def _array_as_tuple(value: object, /) -> object:
    return tuple(value) if _is_sequence(value) else value


def _read_wire_scalar(
    value: object,
    handler: ValidatorFunctionWrapHandler,
    /,
    *,
    validator: SchemaValidator,
) -> object:
    if isinstance(value, str):
        return cast(
            "object", validator.validate_json(_json_bytes(value), strict=True)
        )
    return cast("object", handler(value))


def _wire_scalar(body: CoreSchema, *, ref: str | None) -> CoreSchema:
    try:
        validator = SchemaValidator(body)
        return core_schema.no_info_wrap_validator_function(
            partial(_read_wire_scalar, validator=validator), body, ref=ref
        )
    except SchemaError as error:
        message = "{message}"
        raise _invalid(
            message, kind="codec_schema", context={"message": str(error)}
        ) from error


def _without_ref(schema: CoreSchema) -> CoreSchema:
    return cast(
        "CoreSchema",
        cast(
            "object",
            {
                key: value
                for key, value in cast("Mapping[str, object]", schema).items()
                if key != "ref"
            },
        ),
    )


def _tuple_schema(body: CoreSchema, *, ref: str | None) -> CoreSchema:
    try:
        return core_schema.no_info_before_validator_function(
            _array_as_tuple, _without_ref(body), ref=ref
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _represented(rebuilt: CoreSchema) -> CoreSchema:
    ref = rebuilt.get("ref")
    match rebuilt:
        case {"type": "dataclass"}:
            return _record_schema(rebuilt)
        case {"type": "tuple"}:
            return _tuple_schema(rebuilt, ref=ref)
        case {"type": str(kind)} if kind in _WIRE_SCALARS:
            return _wire_scalar(_without_ref(rebuilt), ref=ref)
        case _:
            return rebuilt


def _transform_schema(
    node: CoreSchema, *, definitions: Mapping[str, DataclassSchema]
) -> CoreSchema:
    ref = node.get("ref")
    match cast("object", node.get("metadata")):
        case {"std_representation": (object() as kind, object() as target)}:
            return _representation(kind, target, ref=ref)
        case _:
            return _transformed_structure(node, definitions=definitions)


def _transformed_structure(
    node: CoreSchema, *, definitions: Mapping[str, DataclassSchema]
) -> CoreSchema:
    if node.get("type") == "union":
        choices = cast("Sequence[object]", node.get("choices"))
        records = _records(choices, definitions=definitions)
        if records and len(records) == len(choices):
            return _record_union(node.get("ref"), records)
        rebuilt = _rebuilt(node, definitions=definitions)
        if len(records) > 1:
            return _mixed_schema(rebuilt, records=records)
        return rebuilt
    return _represented(_rebuilt(node, definitions=definitions))


def _rebuilt(
    node: CoreSchema, *, definitions: Mapping[str, DataclassSchema]
) -> CoreSchema:
    fields = cast("Mapping[str, object]", node)
    transform = partial(_transform, definitions=definitions)
    return cast(
        "CoreSchema",
        cast(
            "object", {key: transform(value) for key, value in fields.items()}
        ),
    )


def _transform(
    node: object, *, definitions: Mapping[str, DataclassSchema]
) -> object:
    transform = partial(_transform, definitions=definitions)
    if is_core_schema(node):
        return _transform_schema(node, definitions=definitions)
    if is_mapping(node):
        return {key: transform(value) for key, value in node.items()}
    if _is_sequence(node):
        members = map(transform, node)
        return tuple(members) if isinstance(node, tuple) else list(members)
    return node


def _definitions(schema: CoreSchema, /) -> Mapping[str, DataclassSchema]:
    match schema:
        case {"type": "definitions", "definitions": definitions}:
            return {
                ref: cast("DataclassSchema", item)
                for item in definitions
                if (ref := item.get("ref")) is not None
                and item.get("type") == "dataclass"
            }
        case _:
            return {}


@final
@stateful
class _Codec:
    validator: SchemaValidator
    serializer: SchemaSerializer


def _schema_error(error: SchemaError, /) -> ValueError:
    return _invalid(
        "{message}", kind="codec_schema", context={"message": str(error)}
    )


def _schema(target: TypeForm[object], /) -> CoreSchema:
    found = adapter(
        cast("typing_extensions.TypeForm[object]", cast("object", target)),
        representations=True,
    )
    if isinstance(found, Err):
        message = "{message}"
        raise _invalid(
            message,
            kind="codec_schema",
            context={"message": found.error.message},
        )
    return found.value.typed.core_schema


@cache
def _codec(target: TypeForm[object], /) -> _Codec:
    source = _schema(target)
    transformed = _transform_schema(source, definitions=_definitions(source))
    exact = exact_literals(transformed)
    try:
        return _Codec(
            validator=SchemaValidator(
                cast("CoreSchema", exact), config={"strict": True}
            ),
            serializer=SchemaSerializer(transformed),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _json_shaped(value: object) -> bool:
    match value:
        case None | str() | bool() | int() | float():
            return True
        case _ if is_mapping(value):
            return all(
                isinstance(key, str) and _json_shaped(item)
                for key, item in value.items()
            )
        case _ if _is_sequence(value):
            return all(map(_json_shaped, value))
        case _:
            return False


def _validated(value: object, target: TypeForm[object], /) -> object:
    validator = _codec(target).validator
    if _json_shaped(value):
        return cast(
            "object", validator.validate_json(_json_bytes(value), strict=True)
        )
    return cast("object", validator.validate_python(value))


def _as_type[T](
    value: object,
    *,
    target: TypeForm[T],
    origin: str = "data",
) -> Result[T, Malformed]:
    try:
        return Ok(cast("T", _validated(value, target)))
    except ValidationError as error:
        return Err(
            Malformed(
                message=validation_message(origin, schema=target, error=error)
            )
        )
    except (SchemaError, ValueError, TypeError, RecursionError) as error:
        return Err(Malformed(message=str(error)))


def _decoder[T](
    target: TypeForm[T], /
) -> Callable[[object], Result[T, Malformed]]:
    return partial(_as_type, target=target)


@final
class as_type[T]:
    __class_getitem__ = staticmethod(_decoder)

    def __new__(cls, _value: object, /) -> Result[T, Malformed]:
        message = "select a target with as_type[T]"
        raise _invalid(message, kind="codec_target")


def _serialized(
    value: object,
    *,
    target: TypeForm[object],
    mode: _WriteMode,
    exclude_none: bool = False,
) -> object:
    return cast(
        "object",
        _codec(target).serializer.to_python(
            value,
            by_alias=True,
            warnings="error",
            context=mode,
            exclude_none=exclude_none,
        ),
    )


def _dump_json(
    value: object,
    *,
    target: TypeForm[object],
    preserve_type: bool,
) -> str:
    mode = _WriteMode.TAGGED if preserve_type else _WriteMode.PLAIN
    data = _serialized(value, target=target, mode=mode)
    text = _json_bytes(data).decode()
    if has_non_json_number(text):
        message = "invalid JSON number in {schema}"
        raise _invalid(
            message, kind="json_number", context={"schema": schema_name(target)}
        )
    return text


def encode_json[T](
    value: T,
    /,
    *,
    schema: TypeForm[T] | None = None,
    preserve_type: bool = True,
) -> Result[str, Malformed]:
    target = schema if schema is not None else type(value)
    try:
        text = _dump_json(
            value,
            target=target,
            preserve_type=preserve_type,
        )
        return Ok(text)
    except PydanticSerializationError:
        return Err(Malformed(message=f"Invalid data for {schema_name(target)}"))
    except (
        SchemaError,
        ValueError,
        TypeError,
        RecursionError,
    ) as error:
        return Err(Malformed(message=str(error)))


def decoded_toml[T](
    text: str | bytes, schema: TypeForm[T], /
) -> Result[T, Malformed]:
    if isinstance(text, str):
        return _decode_toml(text, target=schema)
    return decode_text(text) >> partial(_decode_toml, target=schema)


def _decode_toml[T](
    text: str, /, *, target: TypeForm[T]
) -> Result[T, Malformed]:
    try:
        contents = loads(text)
    except TOMLDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid TOML at line {error.lineno}, column {error.colno}"
            )
        )
    return _as_type(contents, target=target, origin="TOML")


def encoded_toml[T](
    value: T, /, *, schema: TypeForm[T] | None = None
) -> Result[str, Malformed]:
    target = schema if schema is not None else type(value)
    try:
        data = _serialized(
            value, target=target, mode=_WriteMode.TOML, exclude_none=True
        )
    except (
        PydanticSerializationError,
        SchemaError,
        ValueError,
        TypeError,
        RecursionError,
    ):
        return Err(Malformed(message=f"Invalid data for {schema_name(target)}"))
    return toml_text(data, schema=target)
