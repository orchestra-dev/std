from collections.abc import Collection, Mapping
from datetime import date, datetime, time
from enum import Enum, auto
from functools import partial
from typing import Annotated, Final, Protocol, Self, TypeIs, final
lazy from collections.abc import Callable, Sequence

from std._pydantic import configured
from std.collections import CoreSchema, FrozenOrderedSet, SchemaHandler
from std.record import record
from std.result import Result


class TextRepresentable(Protocol):
    @classmethod
    def from_text(cls, text: str, /) -> Result[Self, object]: ...
    def to_text(self) -> str: ...


class _Representation(Enum):
    JSON_TEXT = auto()
    TEXT_FORM = auto()

    def core_schema(
        self, source: object, _handler: SchemaHandler, /
    ) -> CoreSchema:
        representation = (
            JsonText if self is _Representation.JSON_TEXT else TextForm
        )
        return {
            "type": "str",
            "metadata": {"std_representation": (representation, source)},
        }

    __get_pydantic_core_schema__ = core_schema


type JsonText[T] = Annotated[T, _Representation.JSON_TEXT]
type TextForm[T: TextRepresentable] = Annotated[T, _Representation.TEXT_FORM]

type JsonValue = (
    bool
    | int
    | float
    | str
    | Sequence[JsonValue]
    | Mapping[str, JsonValue]
    | None
)
type TomlValue = (
    bool
    | int
    | float
    | str
    | datetime
    | date
    | time
    | Sequence[TomlValue]
    | Mapping[str, TomlValue]
)


@final
@record
class Malformed:
    message: str

    def at(self, origin: str) -> Malformed:
        return Malformed(message=f"{origin}: {self.message}")


_LENGTHED: Final = FrozenOrderedSet((
    "str",
    "bytes",
    "list",
    "tuple",
    "set",
    "frozenset",
    "dict",
))
_RANGED: Final = FrozenOrderedSet(("int", "float", "decimal"))
_PATTERNED: Final = FrozenOrderedSet(("str",))


def _is_schema(value: object) -> TypeIs[CoreSchema]:
    return isinstance(value, Mapping)


def _constrained(
    schema: CoreSchema, /, *, kinds: Collection[str], keys: Mapping[str, object]
) -> CoreSchema:
    match schema:
        case {"type": str() as kind} if kind in kinds:
            return {
                **schema,
                **{
                    key: _combined_bound(key, schema.get(key), added)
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


def _combined_bound(key: str, existing: object, added: object) -> object:
    match key, existing, added:
        case "min_length", int() as lower, int() as bound:
            return max(lower, bound)
        case "max_length", int() as upper, int() as bound:
            return min(upper, bound)
        case _:
            return added


def _bounds(
    *, least: tuple[str, object], most: tuple[str, object]
) -> Mapping[str, object]:
    return {key: bound for key, bound in (least, most) if bound is not None}


def _length_schema(
    length: Length, source: object, handler: SchemaHandler, /
) -> CoreSchema:
    return _constrained(
        handler(source),
        kinds=_LENGTHED,
        keys=_bounds(
            least=("min_length", length.least), most=("max_length", length.most)
        ),
    )


def _range_schema(
    bounds: Range, source: object, handler: SchemaHandler, /
) -> CoreSchema:
    return _constrained(
        handler(source),
        kinds=_RANGED,
        keys=_bounds(least=("ge", bounds.least), most=("le", bounds.most)),
    )


def _pattern_schema(
    pattern: Pattern, source: object, handler: SchemaHandler, /
) -> CoreSchema:
    return _constrained(
        handler(source), kinds=_PATTERNED, keys={"pattern": pattern.regex}
    )


@final
@record
class Length:
    least: int = 0
    most: int | None = None

    __get_pydantic_core_schema__ = _length_schema


@final
@record
class Range:
    least: float | None = None
    most: float | None = None

    __get_pydantic_core_schema__ = _range_schema


@final
@record
class Pattern:
    regex: str

    __get_pydantic_core_schema__ = _pattern_schema


def _listed(name: str, /, *, names: Mapping[str, str]) -> str:
    return names.get(name, name)


def keyed[T](
    convert: Callable[[str], str] | Mapping[str, str], /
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
