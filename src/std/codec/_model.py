from enum import Enum, auto
from functools import cache, partial
from types import UnionType
from typing import (
    Final,
    LiteralString,
    TypeForm,
    TypeIs,
    cast,
    final,
    get_args,
)
lazy from collections.abc import (
    Callable,
    Collection,
    Iterator,
    Mapping,
    Sequence,
)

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
    TAG_REFUSAL,
    adapter,
    exact_literals,
    is_core_schema,
    is_mapping,
    schema_items,
    schema_name,
    validation_message,
)
from std._formats.syntax import JSON, TOML, Syntax
from std._representations import Representation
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
    "decimal",
    "fraction",
    "complex",
))


class _WriteMode(Enum):
    TAGGED = auto()
    PLAIN = auto()
    TOML = auto()
    TOML_TAGGED = auto()
    TOML_PLAIN = auto()

    @property
    def is_toml(self) -> bool:
        return (
            self is _WriteMode.TOML
            or self is _WriteMode.TOML_TAGGED
            or self is _WriteMode.TOML_PLAIN
        )

    @property
    def is_plain(self) -> bool:
        return self is _WriteMode.PLAIN or self is _WriteMode.TOML_PLAIN

    @property
    def is_tagged(self) -> bool:
        return self is _WriteMode.TAGGED or self is _WriteMode.TOML_TAGGED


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


def _read_embedded[V](
    text: str,
    /,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
) -> object:
    match found := syntax.parse(text):
        case Ok(value):
            return _validated(value, target, origin=syntax.name)
        case _:
            error = found.error
            message = "{message}"
            raise _invalid(
                message, kind="encoded_text", context={"message": error.message}
            )


def _write_embedded[V](
    value: object,
    info: SerializationInfo,
    /,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
) -> str:
    context = cast("_WriteMode", info.context)
    mode = _plain(syntax) if context.is_plain else _tagged(syntax)
    match found := _document(value, target=target, syntax=syntax, mode=mode):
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
    text: str,
    /,
    *,
    target: type[TextRepresentable],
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


def _embedded[V](target: object, *, syntax: Syntax[V]) -> _FieldForm:
    declared = cast("TypeForm[object]", target)
    return _FieldForm(
        read=partial(_read_embedded, target=declared, syntax=syntax),
        write=partial(_write_embedded, target=declared, syntax=syntax),
    )


def _field_form(kind: object, target: object, /) -> _FieldForm:
    match kind:
        case Representation.JSON_TEXT:
            return _embedded(target, syntax=JSON)
        case Representation.TOML_TEXT:
            return _embedded(target, syntax=TOML)
        case Representation.TEXT_FORM:
            textual = cast("type[TextRepresentable]", target)
            return _FieldForm(
                read=partial(_read_text, target=textual), write=_write_text
            )
        case _:
            message = "unknown field representation"
            raise _invalid(message, kind="representation")


def _representation(
    kind: object,
    target: object,
    *,
    ref: str | None,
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
    value: object,
    /,
    *,
    identity: str,
    owns_tag: bool,
) -> object:
    if owns_tag or not is_mapping(value):
        return value
    if _TAG not in value:
        return value if isinstance(value, dict) else dict(value)
    if value.get(_TAG) == identity:
        return _untagged(value)
    message = "expected record tag {tag}"
    raise _invalid(message, kind="record_tag", context={"tag": identity})


def _toml_fields(
    fields: Mapping[object, object],
    /,
    *,
    omissible: Collection[str],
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
    body: DataclassSchema,
    /,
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
    first = next(iter(info))
    mode = cast("_WriteMode", first.context)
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
    identity = body.get("cls").__name__
    ref = body.get("ref")
    try:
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
        written = partial(_write_record, identity=identity, omissible=omissible)
        return core_schema.no_info_before_validator_function(
            partial(_record_fields, identity=identity, owns_tag=owns_tag),
            validation,
            ref=ref,
            serialization=core_schema.wrap_serializer_function_ser_schema(
                written,
                schema=schema,
                info_arg=True,
            ),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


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
    field: str,
    records: Sequence[DataclassSchema],
    /,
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
    records: Sequence[DataclassSchema],
    /,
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
    value: Mapping[object, object],
    members: Sequence[type],
    /,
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


def _matched(
    value: Mapping[object, object],
    candidates: Sequence[type],
    /,
) -> object:
    matches = _matches(value, candidates)
    first = next(matches, None)
    if first is None:
        message = "no matching record"
        raise _invalid(message, kind="record_variant")
    if _TAG in value and next(matches, None) is not None:
        message = "ambiguous record"
        raise _invalid(message, kind="record_variant")
    return first


def _matched_record(value: object, candidate: type, /) -> Result[object, None]:
    try:
        return Ok(_validated(value, candidate))
    except ValidationError:
        return Err(None)


def _matches(value: object, candidates: Sequence[type], /) -> Iterator[object]:
    return (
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
        return _untagged(fields)
    if (
        not mode.is_plain
        and sum(member.__name__ == record.__name__ for member in members) > 1
    ):
        _ = _read_union(fields, members=members, discriminator=discriminator)
    return fields


def _untagged(fields: Mapping[object, object], /) -> Mapping[object, object]:
    return {key: field for key, field in fields.items() if key != _TAG}


def _record_union(
    ref: str | None,
    records: Sequence[DataclassSchema],
) -> CoreSchema:
    members = tuple(record.get("cls") for record in records)
    discriminator = _discriminator(records)
    return _variant_schema(
        partial(_read_union, members=members, discriminator=discriminator),
        partial(_write_union, members=members, discriminator=discriminator),
        ref=ref,
    )


def _variant_schema(
    read: Callable[[object], object],
    write: Callable[[object, SerializationInfo], object],
    *,
    ref: str | None,
) -> CoreSchema:
    try:
        return core_schema.no_info_plain_validator_function(
            read,
            ref=ref,
            serialization=core_schema.plain_serializer_function_ser_schema(
                write, info_arg=True
            ),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _choice(
    item: CoreSchema | tuple[CoreSchema, str],
    *,
    definitions: Mapping[str, CoreSchema],
) -> CoreSchema:
    match item:
        case (labeled, _):
            return _choice(labeled, definitions=definitions)
        case {"type": "definition-ref", "schema_ref": str(ref)}:
            return definitions.get(ref, item)
        case _:
            return item


def _external_variants(
    node: CoreSchema | tuple[CoreSchema, str],
    *,
    definitions: Mapping[str, CoreSchema],
) -> Iterator[type]:
    match node:
        case (labeled, _):
            yield from _external_variants(labeled, definitions=definitions)
        case {"type": "definition-ref", "schema_ref": ref} if (
            target := definitions.get(ref)
        ) is not None:
            yield from _external_variants(target, definitions=definitions)
        case {"type": "union", "choices": items}:
            for item in items:
                yield from _external_variants(item, definitions=definitions)
        case {"type": "dataclass", "cls": member}:
            _, owns_tag = _record_field_names(node)
            if owns_tag:
                message = "external record field collides with $type"
                raise _invalid(message, kind="record_tag")
            yield member
        case _:
            message = "expected a union of records for json.External"
            raise _invalid(message, kind="record_variant")


def _read_external(value: object, /, *, members: Mapping[str, type]) -> object:
    if type(value) in members.values():
        return value
    if not is_mapping(value) or len(value) != 1:
        message = "expected a single external record tag"
        raise _invalid(message, kind="record_tag")
    [(tag, body)] = value.items()
    member = members.get(tag) if isinstance(tag, str) else None
    if member is None:
        message = "unknown external record tag"
        raise _invalid(message, kind="record_tag")
    if not is_mapping(body) or _TAG in body:
        message = "expected a record body without $type"
        raise _invalid(message, kind="record_tag")
    return _validated(body, member)


def _write_external(
    value: object,
    info: SerializationInfo,
    /,
    *,
    members: Mapping[str, type],
) -> object:
    member = type(value)
    if members.get(member.__name__) is not member:
        message = "unexpected record variant"
        raise _invalid(message, kind="record_variant")
    mode = cast("_WriteMode", info.context)
    fields = _serialized(value, target=member, mode=mode)
    if not is_mapping(fields):
        message = "expected a record body"
        raise _invalid(message, kind="record_variant")
    return {member.__name__: _untagged(fields)}


def _external_schema(
    source: CoreSchema,
    *,
    ref: str | None,
    definitions: Mapping[str, CoreSchema],
) -> CoreSchema:
    variants = frozenset(_external_variants(source, definitions=definitions))
    members = {member.__name__: member for member in variants}
    if len(members) <= 1 or len(members) != len(variants):
        message = "expected a union of records with distinct external tags"
        raise _invalid(message, kind="record_variant")
    return _variant_schema(
        partial(_read_external, members=members),
        partial(_write_external, members=members),
        ref=ref,
    )


def _prefer_text(
    value: object,
    handler: ValidatorFunctionWrapHandler,
    /,
    *,
    text: SchemaValidator,
) -> object:
    match value:
        case str():
            try:
                return cast("object", text.validate_python(value, strict=True))
            except ValidationError:
                return cast("object", handler(value))
        case _:
            return cast("object", handler(value))


def _is_text_choice(choice: CoreSchema, /) -> bool:
    match choice:
        case {"type": "chain", "steps": steps}:
            return all(map(_is_text_choice, steps))
        case {"type": "str"}:
            return "std_representation" not in choice.get("metadata", {})
        case _:
            return False


def _temporal_union(
    node: CoreSchema,
    *,
    choices: Sequence[CoreSchema],
) -> CoreSchema:
    if not any(
        choice.get("type") in {"date", "time", "datetime"} for choice in choices
    ):
        return node
    strings = tuple(choice for choice in choices if _is_text_choice(choice))
    if not strings:
        return node
    try:
        text = SchemaValidator(core_schema.union_schema([*strings]))
        return core_schema.no_info_wrap_validator_function(
            partial(_prefer_text, text=text),
            _without_ref(node),
            ref=node.get("ref"),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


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
            if len(candidates) != 1:
                return _matched(value, candidates)
            [only] = candidates
            return _validated(value, only)
        first = next(_matches(value, candidates), None)
        if first is not None:
            return first
    return cast("object", handler(value))


def _mixed_schema(
    node: CoreSchema,
    *,
    records: Sequence[DataclassSchema],
) -> CoreSchema:
    try:
        members = tuple(record.get("cls") for record in records)
        return core_schema.no_info_wrap_validator_function(
            partial(_mixed_union, members=members),
            _without_ref(node),
            ref=node.get("ref"),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _array_as_tuple(value: object, /) -> object:
    return tuple(value) if _is_sequence(value) else value


def _read_wire_scalar(
    value: object,
    handler: ValidatorFunctionWrapHandler,
    /,
    *,
    validator: SchemaValidator,
) -> object:
    if type(value) in {str, int, float, bool}:
        data = _json_bytes(value)
        return cast("object", validator.validate_json(data, strict=True))
    return cast("object", handler(value))


def _wire_scalar(body: CoreSchema, *, ref: str | None) -> CoreSchema:
    try:
        validator = SchemaValidator(body)
        return core_schema.no_info_wrap_validator_function(
            partial(_read_wire_scalar, validator=validator), body, ref=ref
        )
    except SchemaError as error:
        raise _schema_error(error) from error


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


def _set_schema(body: CoreSchema) -> CoreSchema:
    inner = _without_ref(body)
    kind = set if body.get("type") == "set" else frozenset
    try:
        return core_schema.json_or_python_schema(
            json_schema=inner,
            python_schema=core_schema.chain_schema([
                core_schema.is_instance_schema(
                    (list, kind), cls_repr=f"list or {kind.__name__}"
                ),
                cast("CoreSchema", cast("object", {**inner, "strict": False})),
            ]),
            ref=body.get("ref"),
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
        case {"type": "set" | "frozenset"}:
            return _set_schema(rebuilt)
        case {
            "type": "json-or-python",
            "python_schema": {"type": "is-instance"},
        }:
            return _wire_scalar(_without_ref(rebuilt), ref=ref)
        case {"type": str(kind)} if kind in _WIRE_SCALARS:
            return _wire_scalar(_without_ref(rebuilt), ref=ref)
        case _:
            return rebuilt


def _transform_schema(
    node: CoreSchema,
    *,
    definitions: Mapping[str, CoreSchema],
) -> CoreSchema:
    ref = node.get("ref")
    match cast("object", node.get("metadata")):
        case {"std_representation": Representation.JSON_EXTERNAL}:
            values = node.get("values_schema")
            return _external_schema(
                cast("CoreSchema", values),
                ref=ref,
                definitions=definitions,
            )
        case {"std_representation": (object() as kind, object() as target)}:
            return _representation(kind, target, ref=ref)
        case _:
            return _transformed_structure(node, definitions=definitions)


def _transformed_structure(
    node: CoreSchema,
    *,
    definitions: Mapping[str, CoreSchema],
) -> CoreSchema:
    match node:
        case {"type": "typed-dict"}:
            return _rebuilt(
                {**node, "config": {**node.get("config", {}), "strict": True}},
                definitions=definitions,
            )
        case {"type": "union", "choices": items}:
            choices = tuple(
                _choice(item, definitions=definitions) for item in items
            )
        case _:
            return _represented(_rebuilt(node, definitions=definitions))
    records = tuple(
        cast("DataclassSchema", choice)
        for choice in choices
        if choice.get("type") == "dataclass"
    )
    if records and len(records) == len(choices):
        return _record_union(node.get("ref"), records)
    rebuilt = _rebuilt(node, definitions=definitions)
    union = (
        _mixed_schema(rebuilt, records=records) if len(records) > 1 else rebuilt
    )
    if node.get("mode") == "left_to_right":
        return union
    return _temporal_union(union, choices=choices)


def _rebuilt(
    node: CoreSchema,
    *,
    definitions: Mapping[str, CoreSchema],
) -> CoreSchema:
    fields = cast("Mapping[object, object]", node)
    transform = partial(_transform, definitions=definitions)
    rebuilt = dict(schema_items(fields, transform))
    return cast("CoreSchema", cast("object", rebuilt))


def _transform(
    node: object,
    *,
    definitions: Mapping[str, CoreSchema],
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


@final
@stateful
class _Wire:
    definitions: Mapping[str, CoreSchema]
    legacy: Sequence[CoreSchema]


def _reread(value: object, /, *, validator: SchemaValidator) -> object:
    data = _json_bytes(value)
    return cast("object", validator.validate_json(data, strict=True))


def _detached(node: CoreSchema, *, wire: _Wire) -> CoreSchema:
    transformed = _transform_schema(
        _without_ref(node), definitions=wire.definitions
    )
    body = cast(
        "CoreSchema",
        exact_literals(transformed),
    )
    try:
        validator = SchemaValidator(
            core_schema.definitions_schema(body, [*wire.legacy])
            if wire.legacy
            else body,
            config={"strict": True},
        )
        return core_schema.no_info_plain_validator_function(
            partial(_reread, validator=validator), ref=node.get("ref")
        )
    except SchemaError as error:
        raise _schema_error(error) from error


def _tag_field(identity: str, /) -> CoreSchema:
    try:
        literal = core_schema.literal_schema([identity])
        tag = core_schema.with_default_schema(
            core_schema.custom_error_schema(
                literal,
                custom_error_type=TAG_REFUSAL,
                custom_error_message="expected record tag {tag}",
                custom_error_context={"tag": identity},
            ),
            default=identity,
        )
    except SchemaError as error:
        raise _schema_error(error) from error
    field = {
        "type": "dataclass-field",
        "name": _TAG,
        "init_only": True,
        "kw_only": True,
        "schema": tag,
    }
    return cast("CoreSchema", cast("object", field))


def _wire_record(body: DataclassSchema, /) -> CoreSchema:
    _, owns_tag = _record_field_names(body)
    arguments = cast("Mapping[str, object]", body.get("schema"))
    declared = cast("Sequence[object]", arguments.get("fields"))
    tagged = (
        arguments
        if owns_tag
        else {
            **arguments,
            "fields": [*declared, _tag_field(body.get("cls").__name__)],
        }
    )
    return cast(
        "CoreSchema",
        cast(
            "object",
            {
                **body,
                "strict": False,
                "config": {**body.get("config", {}), "strict": True},
                "schema": tagged,
            },
        ),
    )


def _prefers_text(node: CoreSchema, *, choices: Sequence[CoreSchema]) -> bool:
    return (
        node.get("mode") != "left_to_right"
        and any(
            choice.get("type") in {"date", "time", "datetime"}
            for choice in choices
        )
        and any(map(_is_text_choice, choices))
    )


def _wire_union(
    node: CoreSchema,
    *,
    choices: Sequence[CoreSchema],
    wire: _Wire,
) -> CoreSchema:
    records = tuple(
        cast("DataclassSchema", choice)
        for choice in choices
        if choice.get("type") == "dataclass"
    )
    if records and len(records) == len(choices):
        return _record_union(node.get("ref"), records)
    if len(records) > 1 or _prefers_text(node, choices=choices):
        return _detached(node, wire=wire)
    return _wire_rebuilt(node, wire=wire)


def _wire_structure(node: CoreSchema, *, wire: _Wire) -> CoreSchema:
    match node:
        case {"type": "typed-dict"}:
            return _wire_rebuilt(
                {**node, "config": {**node.get("config", {}), "strict": True}},
                wire=wire,
            )
        case {"type": "function-before" | "function-wrap", "function": {}}:
            return _detached(node, wire=wire)
        case {"type": "union", "choices": items}:
            choices = tuple(
                _choice(item, definitions=wire.definitions) for item in items
            )
            return _wire_union(node, choices=choices, wire=wire)
        case {"type": "dataclass", "schema": {"type": "dataclass-args"}}:
            rebuilt = _wire_rebuilt(node, wire=wire)
            return _wire_record(cast("DataclassSchema", rebuilt))
        case {"type": "dataclass"}:
            return _detached(node, wire=wire)
        case _:
            return _wire_rebuilt(node, wire=wire)


def _wire_schema(node: CoreSchema, *, wire: _Wire) -> CoreSchema:
    ref = node.get("ref")
    match cast("object", node.get("metadata")):
        case {"std_representation": Representation.JSON_EXTERNAL}:
            values = node.get("values_schema")
            return _external_schema(
                cast("CoreSchema", values),
                ref=ref,
                definitions=wire.definitions,
            )
        case {"std_representation": (object() as kind, object() as target)}:
            return _representation(kind, target, ref=ref)
        case _:
            return _wire_structure(node, wire=wire)


def _wire_rebuilt(node: CoreSchema, *, wire: _Wire) -> CoreSchema:
    fields = cast("Mapping[object, object]", node)
    transform = partial(_wire_transform, wire=wire)
    rebuilt = dict(schema_items(fields, transform))
    return cast("CoreSchema", cast("object", rebuilt))


def _wire_transform(node: object, *, wire: _Wire) -> object:
    transform = partial(_wire_transform, wire=wire)
    if is_core_schema(node):
        return _wire_schema(node, wire=wire)
    if is_mapping(node):
        return {key: transform(value) for key, value in node.items()}
    if _is_sequence(node):
        members = map(transform, node)
        return tuple(members) if isinstance(node, tuple) else list(members)
    return node


def _definitions(schema: CoreSchema, /) -> Mapping[str, CoreSchema]:
    match schema:
        case {"type": "definitions", "definitions": definitions}:
            return {
                ref: item
                for item in definitions
                if (ref := item.get("ref")) is not None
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
    form = cast("object", target)
    match adapter(cast("typing_extensions.TypeForm[object]", form)):
        case Err(error):
            message = "{message}"
            raise _invalid(
                message,
                kind="codec_schema",
                context={"message": error.message},
            )
        case found:
            return found.value.core_schema


def _union_orders(target: object, /) -> Iterator[Sequence[object]]:
    arguments: tuple[object, ...] = get_args(target)
    match target:
        case UnionType():
            yield arguments
        case _:
            pass
    for argument in arguments:
        yield from _union_orders(argument)


def _orders(target: TypeForm[object], /) -> Sequence[Sequence[object]]:
    return () if isinstance(target, type) else tuple(_union_orders(target))


def _codec(target: TypeForm[object], /) -> _Codec:
    return _compiled(target, *_orders(target))


def _wire_validator(target: TypeForm[object], /) -> SchemaValidator:
    return _wired(target, *_orders(target))


@cache
def _source(
    target: TypeForm[object],
    /,
    *_orders: Sequence[object],
) -> CoreSchema:
    return _schema(target)


@cache
def _legacy(
    target: TypeForm[object],
    /,
    *orders: Sequence[object],
) -> tuple[CoreSchema, CoreSchema]:
    source = _source(target, *orders)
    transformed = _transform_schema(source, definitions=_definitions(source))
    return transformed, cast("CoreSchema", exact_literals(transformed))


@cache
def _compiled(target: TypeForm[object], /, *orders: Sequence[object]) -> _Codec:
    transformed, exact = _legacy(target, *orders)
    try:
        return _Codec(
            validator=SchemaValidator(exact, config={"strict": True}),
            serializer=SchemaSerializer(transformed),
        )
    except SchemaError as error:
        raise _schema_error(error) from error


@cache
def _wired(
    target: TypeForm[object],
    /,
    *orders: Sequence[object],
) -> SchemaValidator:
    source = _source(target, *orders)
    _, exact = _legacy(target, *orders)
    wire = _Wire(
        definitions=_definitions(source),
        legacy=tuple(_definitions(exact).values()),
    )
    try:
        schema = exact_literals(_wire_schema(source, wire=wire))
        return SchemaValidator(
            cast("CoreSchema", schema),
            config={"strict": True},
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


def _validated(
    value: object,
    target: TypeForm[object],
    /,
    *,
    origin: str = "data",
) -> object:
    if origin == "JSON" or (origin != "TOML" and _json_shaped(value)):
        return _reread(value, validator=_wire_validator(target))
    return cast("object", _codec(target).validator.validate_python(value))


def typed_value[T](
    value: object,
    *,
    target: TypeForm[T],
    origin: str,
) -> Result[T, Malformed]:
    try:
        validated = _validated(value, target, origin=origin)
        return Ok(cast("T", validated))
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


def _tagged[V](syntax: Syntax[V], /) -> _WriteMode:
    return _WriteMode.TOML if syntax.name == "TOML" else _WriteMode.TAGGED


def _plain[V](syntax: Syntax[V], /) -> _WriteMode:
    return _WriteMode.TOML_PLAIN if syntax.name == "TOML" else _WriteMode.PLAIN


def _document[V](
    value: object,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
    mode: _WriteMode,
) -> Result[str, Malformed]:
    data = _serialized(value, target=target, mode=mode)
    if syntax.accepts(data):
        return syntax.accepted(data)
    return Err(
        Malformed(
            message=f"Invalid {syntax.name} value in {schema_name(target)}"
        )
    )


def _rendered[V](
    value: object,
    /,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
    mode: _WriteMode,
) -> Result[str, Malformed]:
    try:
        return _document(value, target=target, syntax=syntax, mode=mode)
    except PydanticSerializationError:
        return Err(Malformed(message=f"Invalid data for {schema_name(target)}"))
    except (SchemaError, ValueError, TypeError, RecursionError) as error:
        return Err(Malformed(message=str(error)))


def rendered[V](
    value: object,
    /,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
) -> Result[str, Malformed]:
    return _rendered(value, target=target, syntax=syntax, mode=_tagged(syntax))


def rendered_plain[V](
    value: object,
    /,
    *,
    target: TypeForm[object],
    syntax: Syntax[V],
) -> Result[str, Malformed]:
    return _rendered(value, target=target, syntax=syntax, mode=_plain(syntax))
