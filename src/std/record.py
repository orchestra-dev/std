from collections.abc import Callable, Mapping
from copyreg import pickle
from dataclasses import dataclass, field, fields, is_dataclass
from typing import dataclass_transform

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
    built = dataclass(slots=True, kw_only=True)(cls)
    pickle(built, _by_keyword)
    return built


def _by_keyword[T: Exception](
    sent: T,
) -> tuple[
    Callable[[type[T], Mapping[str, object]], T],
    tuple[type[T], Mapping[str, object]],
]:
    held: Mapping[str, object] = (
        {
            each.name: getattr(sent, each.name)
            for each in fields(sent)
            if each.init
        }
        if is_dataclass(sent)
        else {}
    )
    return _rebuilt, (type(sent), held)


def _rebuilt[T: Exception](kind: type[T], held: Mapping[str, object]) -> T:
    return kind(**held)
