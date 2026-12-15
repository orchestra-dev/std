from enum import Enum, auto
from functools import cache, partial
from typing import (
    Final,
    LiteralString,
    TypeForm,
    TypeIs,
    cast,
    final,
)
lazy from collections.abc import Callable, Collection, Mapping, Sequence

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

from std._decode import (
    adapter,
    exact_literals,
    is_core_schema,
    is_mapping,
    schema_name,
    validation_message,
)
from std._formats import json, toml
from std._formats._values import is_json_value, is_toml_table
from std._representations import Representation
from std.codec.json import Value
from std.codec.toml import Table
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import Malformed, TextRepresentable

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
    TOML_TAGGED = auto()
    TOML_PLAIN = auto()

    @property
    def is_toml(self) -> bool:
        return self in {
            _WriteMode.TOML,
            _WriteMode.TOML_TAGGED,
            _WriteMode.TOML_PLAIN,
        }

    @property
    def is_plain(self) -> bool:
        return self in {_WriteMode.PLAIN, _WriteMode.TOML_PLAIN}

    @property
    def is_tagged(self) -> bool:
        return self in {_WriteMode.TAGGED, _WriteMode.TOML_TAGGED}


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


def _read_embedded(
    text: str,
    /,
    *,
    target: TypeForm[object],
    decode: Callable[[str], Result[object, Malformed]],
) -> object:
    match found := decode(text):
        case Ok(value) if decode is toml.decode:
            return cast(
                "object", _codec(target).validator.validate_python(value)
            )
        case Ok(value):
            return _validated(value, target)
        case _:
            error = found.error
            message = "{message}"
            raise _invalid(
                message, kind="encoded_text", context={"message": error.message}
            )


def _write_embedded(
    value: object,
    info: SerializationInfo,
    /,
    *,
    target: TypeForm[object],
    format_type: TypeForm[object],
) -> str:
    context = cast("_WriteMode", info.context)
    if cast("object", format_type) is Value:
        mode = _WriteMode.PLAIN if context.is_plain else _WriteMode.TAGGED
        found = _json_document(value, target=target, mode=mode) >> json.encode
    else:
        mode = _WriteMode.TOML_PLAIN if context.is_plain else _WriteMode.TOML
        found = _toml_document(value, target=target, mode=mode) >> toml.encode
    match found:
        case Ok(wire):
            return wire
        case _:
            message = "{message}"
            raise _invalid(
                message,
                kind="encoded_text",
                context={"message": found.error.message},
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
        case Representation.JSON_TEXT:
            declared = cast("TypeForm[object]", target)
            return _FieldForm(
                read=partial(
                    _read_embedded, target=declared, decode=json.decode
                ),
                write=partial(
                    _write_embedded, target=declared, format_type=Value
                ),
            )
        case Representation.TOML_TEXT:
            declared = cast("TypeForm[object]", target)
            return _FieldForm(
                read=partial(
                    _read_embedded, target=declared, decode=toml.decode
                ),
                write=partial(
                    _write_embedded, target=declared, format_type=Table
                ),
            )
        case Representation.TEXT_FORM:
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


def _record_fields(
    value: object, /, *, identity: str, owns_tag: bool
) -> object:
    if owns_tag or not is_mapping(value):
        return value
    if _TAG not in value or value.get(_TAG) == identity:
        return {key: field for key, field in value.items() if key != _TAG}
    message = "expected record tag {tag}"
    raise _invalid(message, kind="record_tag", context={"tag": identity})


def _toml_fields(
    fields: Mapping[object, object], /, *, omissible: Collection[str]
) -> Mapping[object, object]:
    if any(
        field is None and key not in omissible for key, field in fields.items()
    ):
        message = "TOML cannot represent null in a required field"
        raise _invalid(message, kind="toml_value")
    return {key: field for key, field in fields.items() if field is not None}


def _defaults_to_none(schema: CoreSchema, /) -> bool:
    match schema:
        case {"type": "default", "default": None}:
            return True
        case _:
            return False


def _record_field_names(
    body: DataclassSchema, /
) -> tuple[frozenset[str], bool]:
    match body.get("schema"):
        case {"type": "dataclass-args", "fields": fields}:
            omissible = frozenset(
                field.get("serialization_alias", field.get("name"))
                for field in fields
                if _defaults_to_none(field.get("schema"))
            )
            owns_tag = any(
                field.get("serialization_alias", field.get("name")) == _TAG
                or field.get("validation_alias", field.get("name")) == _TAG
                for field in fields
            )
            return omissible, owns_tag
        case _:
            return frozenset(), False


def _write_record(
    value: object,
    handler: SerializerFunctionWrapHandler,
    /,
    *info: SerializationInfo,
    identity: str,
    omissible: Collection[str],
) -> object:
    fields = cast("object", handler(value))
    mode = cast("_WriteMode", next(iter(info)).context)
    if not is_mapping(fields):
        return fields
    represented = (
        _toml_fields(fields, omissible=omissible) if mode.is_toml else fields
    )
    if not mode.is_tagged:
        return represented
    if _TAG in represented:
        message = "field collides with $type"
        raise _invalid(message, kind="record_tag")
    return {_TAG: identity, **represented}


def _record_schema(body: DataclassSchema) -> CoreSchema:
    try:
        identity = body.get("cls").__name__
        ref = body.get("ref")
        omissible, owns_tag = _record_field_names(body)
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
            partial(_record_fields, identity=identity, owns_tag=owns_tag),
            validation,
            ref=ref,
            serialization=core_schema.wrap_serializer_function_ser_schema(
                partial(_write_record, identity=identity, omissible=omissible),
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
    context = cast("_WriteMode", info.context)
    mode = _WriteMode.TOML_TAGGED if context is _WriteMode.TOML else context
    fields = _serialized(value, target=record, mode=mode)
    if not is_mapping(fields):
        return fields
    if discriminator is not None:
        return {key: field for key, field in fields.items() if key != _TAG}
    if (
        not mode.is_plain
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


def typed_value[T](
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


def _serialized(
    value: object,
    *,
    target: TypeForm[object],
    mode: _WriteMode,
) -> object:
    return cast(
        "object",
        _codec(target).serializer.to_python(
            value,
            mode="python" if mode.is_toml else "json",
            by_alias=True,
            warnings="error",
            context=mode,
        ),
    )


def _json_document(
    value: object, *, target: TypeForm[object], mode: _WriteMode
) -> Result[Value, Malformed]:
    data = _serialized(value, target=target, mode=mode)
    if is_json_value(data):
        return Ok(data)
    return Err(
        Malformed(message=f"Invalid JSON value in {schema_name(target)}")
    )


def _toml_document(
    value: object, *, target: TypeForm[object], mode: _WriteMode
) -> Result[Table, Malformed]:
    data = _serialized(value, target=target, mode=mode)
    if is_toml_table(data):
        return Ok(data)
    return Err(
        Malformed(message=f"Invalid TOML value in {schema_name(target)}")
    )


def wire_value[T](
    value: object,
    /,
    *,
    format_type: TypeForm[T],
    schema: TypeForm[object] | None = None,
    preserve_type: bool = True,
) -> Result[T, Malformed]:
    target = schema if schema is not None else type(value)
    try:
        if cast("object", format_type) is Value:
            mode = _WriteMode.TAGGED if preserve_type else _WriteMode.PLAIN
            return cast(
                "Result[T, Malformed]",
                _json_document(value, target=target, mode=mode),
            )
        if cast("object", format_type) is Table:
            mode = _WriteMode.TOML if preserve_type else _WriteMode.TOML_PLAIN
            return cast(
                "Result[T, Malformed]",
                _toml_document(value, target=target, mode=mode),
            )
        return Err(Malformed(message="Select json.Value or toml.Table"))
    except PydanticSerializationError:
        return Err(Malformed(message=f"Invalid data for {schema_name(target)}"))
    except (SchemaError, ValueError, TypeError, RecursionError) as error:
        return Err(Malformed(message=str(error)))
