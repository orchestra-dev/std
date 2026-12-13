from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import dataclass_transform


def configured[T](cls: type[T], /, *, config: Mapping[str, object]) -> type[T]:
    existing: Mapping[str, object] = getattr(cls, "__pydantic_config__", {})
    setattr(cls, "__pydantic_config__", {**existing, **config})
    return cls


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
    return dataclass(slots=True, kw_only=True)(cls)
