import dataclasses
from collections.abc import Callable, Mapping
from copyreg import pickle
from dataclasses import dataclass, is_dataclass
from functools import partial
from typing import (
    Final,
    Literal,
    cast,
    dataclass_transform,
    overload,
)

from std._error_parts import by_parts
from std._fields import Flag, Length, OneOf, Option, Pattern, Positional, Range
from std._plain import holds_fields, plain, rebuilt
from std._pydantic import configured
from std._record_class import fill_record, record_class

field: Final = dataclasses.field
fields: Final = dataclasses.fields
is_record: Final = is_dataclass
MISSING: Final = dataclasses.MISSING
type Field[T] = dataclasses.Field[T]
to: Final = partial


def amend[R](old: R, new: partial[R], /) -> R:
    if new.args or not holds_fields(old):
        message = "amend takes a record and to(Record, field=value)"
        raise TypeError(message)
    return rebuilt(old, **new.keywords)


def fill(new: object, values: Mapping[str, object], /) -> None:
    fill_record(new, values)


def amended[R](*, by: partial[R]) -> Callable[[R], R]:
    def step(old: R, /) -> R:
        return amend(old, by)

    return step


def _shaped[F](_model: F, made: object, /) -> F:
    return cast("F", made)


asdict: Final = _shaped(dataclasses.asdict, plain)


def _recorded[T](
    cls: type[T],
    /,
    *,
    unknown: Literal["forbid", "ignore"],
) -> type[T]:
    return configured(record_class(cls, eq=True), config={"extra": unknown})


@overload
def record[T](cls: type[T]) -> type[T]: ...


@overload
def record[T](
    *,
    unknown: Literal["forbid", "ignore"] = "forbid",
) -> Callable[[type[T]], type[T]]: ...


@dataclass_transform(
    frozen_default=True,
    kw_only_default=True,
    field_specifiers=(
        field,
        Length,
        Range,
        Pattern,
        Positional,
        Option,
        Flag,
        OneOf,
    ),
    skip_replace=True,
)
def record[T](
    cls: type[T] | None = None,
    *,
    unknown: Literal["forbid", "ignore"] = "forbid",
) -> type[T] | Callable[[type[T]], type[T]]:
    if cls is None:
        return partial(_recorded, unknown=unknown)
    return _recorded(cls, unknown=unknown)


@dataclass_transform(
    frozen_default=True,
    kw_only_default=True,
    eq_default=False,
    field_specifiers=(
        field,
        Length,
        Range,
        Pattern,
        Positional,
        Option,
        Flag,
        OneOf,
    ),
    skip_replace=True,
)
def stateful[T](cls: type[T]) -> type[T]:
    return record_class(cls, eq=False)


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    built = dataclass(kw_only=True)(cls)
    pickle(built, by_parts)
    return built
