from dataclasses import MISSING
from typing import Annotated, cast, dataclass_transform, final, get_args

from std._record_class import record_class
lazy from std import schema
lazy from std.collections import CoreSchema, SchemaHandler


@dataclass_transform(frozen_default=True, kw_only_default=True)
def _kind[T](cls: type[T], /) -> type[T]:
    return record_class(cls, eq=True)


def _inner(declared: object, /, *, otherwise: object) -> object:
    match cast("tuple[object, ...]", get_args(declared)):
        case (inner,):
            return inner
        case _:
            return otherwise


@final
@_kind
class Length[T]:
    least: int = 0
    most: int | None = None
    default: object = ...

    def field_default(self) -> object:
        return MISSING if self.default is ... else self.default

    def declared_as(self, declared: object, /) -> object:
        inner = _inner(declared, otherwise=None)
        return declared if inner is None else Annotated[inner, self]

    def __get_pydantic_core_schema__(
        self, source: object, handler: SchemaHandler, /
    ) -> CoreSchema:
        return schema.length_schema(
            source, handler, least=self.least, most=self.most
        )


@final
@_kind
class Range[T]:
    least: float | None = None
    most: float | None = None
    default: object = ...

    def field_default(self) -> object:
        return MISSING if self.default is ... else self.default

    def declared_as(self, declared: object, /) -> object:
        inner = _inner(declared, otherwise=None)
        return declared if inner is None else Annotated[inner, self]

    def __get_pydantic_core_schema__(
        self, source: object, handler: SchemaHandler, /
    ) -> CoreSchema:
        return schema.range_schema(
            source, handler, least=self.least, most=self.most
        )


@final
@_kind
class Pattern:
    regex: str
    default: object = ...

    def field_default(self) -> object:
        return MISSING if self.default is ... else self.default

    def declared_as(self, _declared: object, /) -> object:
        return Annotated[str, self]

    def __get_pydantic_core_schema__(
        self, source: object, handler: SchemaHandler, /
    ) -> CoreSchema:
        return schema.pattern_schema(source, handler, regex=self.regex)
