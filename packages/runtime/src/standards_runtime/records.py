from dataclasses import dataclass, field
from typing import dataclass_transform


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(field,)
)
def record[T](cls: type[T]) -> type[T]:
    return dataclass(frozen=True, slots=True, kw_only=True)(cls)


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    return dataclass(slots=True, kw_only=True)(cls)
