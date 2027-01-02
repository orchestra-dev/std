from functools import partial
from typing import (
    Annotated,
    Final,
    TypeIs,
    get_args,
    get_origin,
)
lazy from collections.abc import (
    Callable,
    Collection,
    Iterator,
    Mapping,
    Sequence,
)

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
    SchemaError,
)
from pydantic_core.core_schema import CoreSchema

from std.collections import FrozenOrderedDict
from std.result import Err, Ok, Result
from std.schema import Malformed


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


def _declared_default(node: Mapping[object, object], key: object, /) -> bool:
    return key == "default" and node.get("type") == "default"


def schema_items(
    node: Mapping[object, object],
    transform: Callable[[object], object],
    /,
) -> Iterator[tuple[object, object]]:
    for key, item in node.items():
        yield key, item if _declared_default(node, key) else transform(item)


def _allows_untyped(value: object) -> bool:
    if is_mapping(value):
        added_fields_are_untyped = (
            value.get("extra_behavior") == "allow"
            and value.get("extras_schema") is None
        )
        return (
            value.get("type") == "any"
            or added_fields_are_untyped
            or any(
                _allows_untyped(child)
                for key, child in value.items()
                if not _declared_default(value, key)
            )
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


TAG_REFUSAL: Final = "record_tag_field"


def _record_location(detail: ErrorDetails, /) -> Sequence[int | str]:
    location = detail.get("loc")
    return location[:-1] if detail.get("type") == TAG_REFUSAL else location


def _is_reported(
    detail: ErrorDetails,
    /,
    *,
    refused: Collection[Sequence[int | str]],
) -> bool:
    location = _record_location(detail)
    enclosing = len(location) - (detail.get("type") == TAG_REFUSAL)
    return not any(
        location[:depth] in refused for depth in range(enclosing + 1)
    )


def _reported(details: Sequence[ErrorDetails], /) -> Sequence[ErrorDetails]:
    refused = frozenset(
        _record_location(detail)
        for detail in details
        if detail.get("type") == TAG_REFUSAL
    )
    if not refused:
        return details
    return tuple(
        detail for detail in details if _is_reported(detail, refused=refused)
    )


def _refusal(detail: ErrorDetails) -> str:
    path = _path(_record_location(detail))
    described = _kind(detail.get("type"), message=detail.get("msg"))
    return f"{path}: {described}" if path else described


_LISTED: Final = 10


def validation_message(
    origin: str,
    *,
    schema: object,
    error: ValidationError,
) -> str:
    details = _reported(
        error.errors(
            include_context=False, include_input=False, include_url=False
        )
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


def _matches_numbers(expected: object) -> TypeIs[Sequence[object]]:
    return _is_sequence(expected) and not all(
        type(member) is str for member in expected
    )


def exact_literals(value: object) -> object:
    if is_mapping(value):
        rebuilt = dict(schema_items(value, exact_literals))
        expected = value.get("expected")
        if value.get("type") == "literal" and _matches_numbers(expected):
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


def adapter[T](
    schema: typing_extensions.TypeForm[T],
) -> Result[TypeAdapter[T], Malformed]:
    try:
        typed = TypeAdapter[T](schema)
    except (PydanticUserError, SchemaError, RuntimeError) as error:
        return Err(
            Malformed(
                message=f"The schema for {schema_name(schema)} doesn't compile: {error}"
            )
        )
    if _allows_untyped(typed.core_schema):
        return Err(
            Malformed(
                message=f"The schema for {schema_name(schema)} allows untyped values"
            )
        )
    return Ok(typed)
