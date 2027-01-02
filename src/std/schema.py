from collections.abc import Collection, Mapping
from functools import partial
from re import fullmatch
from typing import Annotated, ClassVar, Final, Protocol, Self, TypeIs, final
lazy from collections.abc import Callable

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


def _outside(size: int, /, *, least: int | None, most: int | None) -> bool:
    below = least is not None and size < least
    return below or (most is not None and size > most)


def _value_schema(kind: type[Text | Whole], _handler: object, /) -> CoreSchema:
    return {
        "type": "function-after",
        "function": {"type": "no-info", "function": kind},
        "schema": {"type": kind.plain, "strict": True},
    }


class Text(str):
    __slots__: tuple[()] = ()
    plain: ClassVar[str] = "str"
    pattern: ClassVar[str | None] = None
    least: ClassVar[int | None] = None
    most: ClassVar[int | None] = None

    def __init_subclass__(
        cls,
        *,
        pattern: str | None = None,
        least: int | None = None,
        most: int | None = None,
    ) -> None:
        cls.pattern = pattern
        cls.least = least
        cls.most = most

    def __init__(self, raw: str, /) -> None:
        if _outside(len(raw), least=self.least, most=self.most):
            message = f"{raw!r} has {len(raw)} characters"
            raise ValueError(message)
        if self.pattern is not None and not fullmatch(self.pattern, raw):
            message = f"{raw!r} does not match {self.pattern}"
            raise ValueError(message)

    @classmethod
    def of(cls, raw: str, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValueError as error:
            return Err(Malformed(message=str(error)))

    __get_pydantic_core_schema__: Final = staticmethod(_value_schema)


class Whole(int):
    __slots__: tuple[()] = ()
    plain: ClassVar[str] = "int"
    least: ClassVar[int | None] = None
    most: ClassVar[int | None] = None

    def __init_subclass__(
        cls,
        *,
        least: int | None = None,
        most: int | None = None,
    ) -> None:
        cls.least = least
        cls.most = most

    def __init__(self, raw: int, /) -> None:
        if _outside(raw, least=self.least, most=self.most):
            message = f"{raw} is outside {self.least} to {self.most}"
            raise ValueError(message)

    @classmethod
    def of(cls, raw: int, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValueError as error:
            return Err(Malformed(message=str(error)))

    __get_pydantic_core_schema__: Final = staticmethod(_value_schema)


def to_bytes(value: bytes | str, /) -> Result[bytes, Malformed]:
    match value:
        case bytes():
            return Ok(value)
        case _:
            try:
                return Ok(value.encode("utf-8"))
            except UnicodeEncodeError as error:
                return Err(
                    Malformed(
                        message=f"Invalid UTF-8 at character {error.start}"
                    )
                )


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
