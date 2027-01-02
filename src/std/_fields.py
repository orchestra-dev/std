from collections.abc import Collection, Mapping
from dataclasses import MISSING
from functools import partial
from typing import (
    Annotated,
    Final,
    TypeIs,
    cast,
    dataclass_transform,
    final,
    get_args,
)

from std._pydantic import checked_set_length
from std._record_class import KINDS, record_class
from std.collections import CoreSchema, FrozenOrderedSet, SchemaHandler

_LENGTHED: Final = FrozenOrderedSet(
    "str",
    "bytes",
    "list",
    "tuple",
    "set",
    "frozenset",
    "dict",
)
_RANGED: Final = FrozenOrderedSet("int", "float", "decimal")
_PATTERNED: Final = FrozenOrderedSet("str")


def _is_schema(value: object) -> TypeIs[CoreSchema]:
    return isinstance(value, Mapping)


def _target(source: object, handler: SchemaHandler, /) -> CoreSchema:
    schema = handler(source)
    if schema.get("type") != "definition-ref":
        return schema
    resolved = handler.resolve_ref_schema(schema)
    return {key: value for key, value in resolved.items() if key != "ref"}


def _constrained(
    schema: CoreSchema,
    /,
    *,
    kinds: Collection[str],
    keys: Mapping[str, object],
) -> CoreSchema:
    match schema:
        case {"type": "str", "pattern": _} if "pattern" in keys:
            return {"type": "chain", "steps": [schema, {"type": "str", **keys}]}
        case {
            "type": "chain",
            "steps": [object() as first, object() as second],
        } if _is_schema(second):
            return {
                **schema,
                "steps": [first, _constrained(second, kinds=kinds, keys=keys)],
            }
        case {"type": str() as kind} if kind in kinds:
            return {
                **schema,
                **{
                    key: _combined_bound(key, schema.get(key), added=added)
                    for key, added in keys.items()
                },
            }
        case {"schema": inner} if _is_schema(inner):
            return {
                **schema,
                "schema": _constrained(inner, kinds=kinds, keys=keys),
            }
        case _:
            return {"type": "invalid"}


def _combined_bound(key: str, existing: object, *, added: object) -> object:
    match key, existing, added:
        case (
            ("min_length" | "ge"),
            (int() | float()) as lower,
            (int() | float()) as bound,
        ):
            return max(lower, bound)
        case (
            ("max_length" | "le"),
            (int() | float()) as upper,
            (int() | float()) as bound,
        ):
            return min(upper, bound)
        case _:
            return added


def _bounds(
    *,
    least: tuple[str, object],
    most: tuple[str, object],
) -> Mapping[str, object]:
    return {key: bound for key, bound in (least, most) if bound is not None}


def _counts_distinct(schema: CoreSchema, /) -> bool:
    match schema:
        case {"type": "function-after", "function": check, "schema": inner} if (
            _is_schema(check) and _is_schema(inner)
        ):
            normalizes = check.get("function") is FrozenOrderedSet.of
            return normalizes or _counts_distinct(inner)
        case _:
            return False


@dataclass_transform(frozen_default=True, kw_only_default=True)
def _kind[T](cls: type[T], /) -> type[T]:
    return record_class(cls, eq=True)


def _bounded(declared: object, bound: object, /) -> object:
    match cast("tuple[object, ...]", get_args(declared)):
        case (inner,):
            return Annotated[inner, bound]
        case _:
            return declared


def _default(given: object, /) -> object:
    return MISSING if given is ... else given


@final
@_kind
class Length[T]:
    least: int = 0
    most: int | None = None
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    def declared_as(self, declared: object, /) -> object:
        return _bounded(declared, self)

    def _core_schema(
        self,
        source: object,
        handler: SchemaHandler,
        /,
    ) -> CoreSchema:
        schema = _target(source, handler)
        if _counts_distinct(schema):
            check = partial(
                checked_set_length, least=self.least, most=self.most
            )
            return {
                "type": "function-after",
                "function": {"type": "no-info", "function": check},
                "schema": schema,
            }
        return _constrained(
            schema,
            kinds=_LENGTHED,
            keys=_bounds(
                least=("min_length", self.least), most=("max_length", self.most)
            ),
        )

    __get_pydantic_core_schema__ = _core_schema


@final
@_kind
class Range[T]:
    least: float | None = None
    most: float | None = None
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    def declared_as(self, declared: object, /) -> object:
        return _bounded(declared, self)

    def _core_schema(
        self,
        source: object,
        handler: SchemaHandler,
        /,
    ) -> CoreSchema:
        return _constrained(
            _target(source, handler),
            kinds=_RANGED,
            keys=_bounds(least=("ge", self.least), most=("le", self.most)),
        )

    __get_pydantic_core_schema__ = _core_schema


@final
@_kind
class Pattern:
    regex: str
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    def declared_as(self, _declared: object, /) -> object:
        return Annotated[str, self]

    def _core_schema(
        self,
        source: object,
        handler: SchemaHandler,
        /,
    ) -> CoreSchema:
        return _constrained(
            _target(source, handler),
            kinds=_PATTERNED,
            keys={"pattern": self.regex},
        )

    __get_pydantic_core_schema__ = _core_schema


def _inner(declared: object, /) -> object:
    match cast("tuple[object, ...]", get_args(declared)):
        case (inner,):
            return inner
        case _:
            return declared


@final
@_kind
class Positional[T]:
    text: str = ""
    metavar: str | None = None
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    @staticmethod
    def declared_as(declared: object, /) -> object:
        return _inner(declared)


@final
@_kind
class Option[T]:
    text: str = ""
    short: str | None = None
    metavar: str | None = None
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    @staticmethod
    def declared_as(declared: object, /) -> object:
        return _inner(declared)


@final
@_kind
class Flag[T]:
    on: object
    default: object
    text: str = ""
    spelling: str | None = None

    def field_default(self) -> object:
        return _default(self.default)

    @staticmethod
    def declared_as(declared: object, /) -> object:
        return _inner(declared)


@final
@_kind
class OneOf[T]:
    default: object = ...

    def field_default(self) -> object:
        return _default(self.default)

    @staticmethod
    def declared_as(declared: object, /) -> object:
        return _inner(declared)


def kinds(kind: type, /) -> Mapping[str, object]:
    none: Mapping[str, object] = frozendict()
    found: object = getattr(kind, KINDS, none)
    return cast("Mapping[str, object]", found)
