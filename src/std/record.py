from copyreg import pickle
from dataclasses import dataclass, field
from typing import dataclass_transform

from std._error_parts import by_parts
from std._pydantic import configured


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(field,)
)
def record[T](cls: type[T]) -> type[T]:
    built = dataclass(frozen=True, slots=True, kw_only=True)(cls)
    return configured(built, config={"extra": "forbid"})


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
