from collections.abc import Collection, Mapping
from functools import cache, partial
from typing import (
    Annotated,
    ClassVar,
    Final,
    Protocol,
    Self,
    TypeIs,
    cast,
    final,
)
lazy from collections.abc import Callable

lazy from pydantic_core import SchemaValidator, ValidationError
lazy from pydantic_core.core_schema import CoreSchema as Checked


from std._pydantic import checked_set_length, configured
from std._representations import Representation
from std.collections import CoreSchema, FrozenOrderedSet, SchemaHandler
from std.record import record
from std.result import Err, Ok, Result


class TextRepresentable(Protocol):
    @classmethod
    def from_text(cls, text: str, /) -> Result[Self, object]: ...
    def to_text(self) -> str: ...


type TextForm[T: TextRepresentable] = Annotated[T, Representation.TEXT_FORM]


@final
@record
class Malformed:
    message: str

    def at(self, origin: str) -> Malformed:
        return Malformed(message=f"{origin}: {self.message}")


def _limits(**limits: object) -> Mapping[str, object]:
    return {key: limit for key, limit in limits.items() if limit is not None}


@cache
def _checker(kind: type[Text | Whole], /) -> SchemaValidator:
    return SchemaValidator(cast("Checked", kind.allowed()))


def _refused(kind: type, error: ValidationError, /) -> Malformed:
    reasons = "; ".join(found["msg"] for found in error.errors())
    return Malformed(message=f"not a {kind.__name__}: {reasons}")


class Text(str):
    __slots__: tuple[()] = ()
    _allowed: ClassVar[CoreSchema] = {"type": "str", "strict": True}

    def __init_subclass__(
        cls,
        *,
        pattern: str | None = None,
        least: int | None = None,
        most: int | None = None,
    ) -> None:
        cls._allowed = {
            **cls._allowed,
            **_limits(
                pattern=pattern and f"^(?:{pattern})$",
                min_length=least,
                max_length=most,
            ),
        }

    @classmethod
    def allowed(cls) -> CoreSchema:
        return cls._allowed

    def __new__(cls, raw: str, /) -> Self:
        return str.__new__(cls, cast("str", _checker(cls).validate_python(raw)))

    @classmethod
    def of(cls, raw: str, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValidationError as error:
            return Err(_refused(cls, error))

    @classmethod
    def __get_pydantic_core_schema__(
        cls, _source: object, _handler: object, /
    ) -> CoreSchema:
        return {
            "type": "function-after",
            "function": {
                "type": "no-info",
                "function": partial(str.__new__, cls),
            },
            "schema": cls._allowed,
        }


class Whole(int):
    __slots__: tuple[()] = ()
    _allowed: ClassVar[CoreSchema] = {"type": "int", "strict": True}

    def __init_subclass__(
        cls, *, least: int | None = None, most: int | None = None
    ) -> None:
        cls._allowed = {**cls._allowed, **_limits(ge=least, le=most)}

    @classmethod
    def allowed(cls) -> CoreSchema:
        return cls._allowed

    def __new__(cls, raw: int, /) -> Self:
        return int.__new__(cls, cast("int", _checker(cls).validate_python(raw)))

    @classmethod
    def of(cls, raw: int, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValidationError as error:
            return Err(_refused(cls, error))

    @classmethod
    def __get_pydantic_core_schema__(
        cls, _source: object, _handler: object, /
    ) -> CoreSchema:
        return {
            "type": "function-after",
            "function": {
                "type": "no-info",
                "function": partial(int.__new__, cls),
            },
            "schema": cls._allowed,
        }


_LENGTHED: Final = FrozenOrderedSet(
    "str", "bytes", "list", "tuple", "set", "frozenset", "dict"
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


@final
@record
class Length:
    least: int = 0
    most: int | None = None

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
@record
class Range:
    least: float | None = None
    most: float | None = None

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
@record
class Pattern:
    regex: str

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


def _listed(name: str, /, *, names: Mapping[str, str]) -> str:
    return names.get(name, name)


def keyed[T](
    convert: Callable[[str], str] | Mapping[str, str],
    /,
) -> Callable[[type[T]], type[T]]:
    generator = (
        partial(_listed, names=convert)
        if isinstance(convert, Mapping)
        else convert
    )
    return partial(configured, config={"alias_generator": generator})


def kebab(name: str, /) -> str:
    return name.replace("_", "-")


def pascal(name: str, /) -> str:
    return "".join(part.capitalize() for part in name.split("_"))


def camel(name: str, /) -> str:
    converted = pascal(name)
    return converted[:1].lower() + converted[1:]
