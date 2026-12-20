from collections.abc import Callable
from copyreg import pickle
from dataclasses import dataclass, field
from functools import partial
from typing import Literal, dataclass_transform, overload

from std._error_parts import by_parts
from std._pydantic import configured


def _recorded[T](
    cls: type[T], /, *, unknown: Literal["forbid", "ignore"]
) -> type[T]:
    built = dataclass(frozen=True, slots=True, kw_only=True)(cls)
    return configured(built, config={"extra": unknown})


@overload
def record[T](cls: type[T]) -> type[T]: ...


@overload
def record[T](
    *, unknown: Literal["forbid", "ignore"] = "forbid"
) -> Callable[[type[T]], type[T]]: ...


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(field,)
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
    field_specifiers=(field,),
)
def stateful[T](cls: type[T]) -> type[T]:
    return dataclass(frozen=True, slots=True, kw_only=True, eq=False)(cls)


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    built = dataclass(kw_only=True)(cls)
    pickle(built, by_parts)
    return built
