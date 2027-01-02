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
from std._kinds import Length, Pattern, Range
from std._plain import plain
from std._pydantic import configured
from std._record_class import KINDS, record_class

field: Final = dataclasses.field
fields: Final = dataclasses.fields
replace: Final = dataclasses.replace
is_record: Final = is_dataclass
MISSING: Final = dataclasses.MISSING
type Field[T] = dataclasses.Field[T]
to: Final = partial


def amend[R](old: R, new: partial[R], /) -> R:
    if new.args or not is_dataclass(old) or isinstance(old, type):
        message = "amend takes a record and to(Record, field=value)"
        raise TypeError(message)
    return replace(old, **new.keywords)


def kinds(kind: type, /) -> Mapping[str, object]:
    return cast("Mapping[str, object]", getattr(kind, KINDS, frozendict()))


def amended[R](*, by: partial[R]) -> Callable[[R], R]:
    def step(old: R, /) -> R:
        return amend(old, by)

    return step


def _shaped[F](_model: F, made: object, /) -> F:
    return cast("F", made)


asdict: Final = _shaped(dataclasses.asdict, plain)


def _recorded[T](
    cls: type[T], /, *, unknown: Literal["forbid", "ignore"]
) -> type[T]:
    return configured(record_class(cls, eq=True), config={"extra": unknown})


@overload
def record[T](cls: type[T]) -> type[T]: ...


@overload
def record[T](
    *, unknown: Literal["forbid", "ignore"] = "forbid"
) -> Callable[[type[T]], type[T]]: ...


@dataclass_transform(
    frozen_default=True,
    kw_only_default=True,
    field_specifiers=(field, Length, Range, Pattern),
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
    field_specifiers=(field, Length, Range, Pattern),
    skip_replace=True,
)
def stateful[T](cls: type[T]) -> type[T]:
    return record_class(cls, eq=False)


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    built = dataclass(kw_only=True)(cls)
    pickle(built, by_parts)
    return built
