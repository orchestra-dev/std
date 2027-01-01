import dataclasses
from collections.abc import Callable, Hashable, Sequence
from copyreg import pickle
from dataclasses import dataclass, is_dataclass
from functools import partial, update_wrapper
from operator import methodcaller
from types import GenericAlias, new_class
from typing import (
    Final,
    Literal,
    Protocol,
    cast,
    dataclass_transform,
    final,
    overload,
    override,
)

from std._error_parts import by_parts
from std._pydantic import configured

field: Final = dataclasses.field
fields: Final = dataclasses.fields
replace: Final = dataclasses.replace
asdict: Final = dataclasses.asdict
is_record: Final = is_dataclass
MISSING: Final = dataclasses.MISSING
type Field[T] = dataclasses.Field[T]

_HASH: Final = "std_record_hash"


class _KeepsHash(Protocol):
    std_record_hash: int


@final
class _HashedOnce:
    __slots__: Sequence[str] = ()

    @override
    def __hash__(self: _KeepsHash) -> int:
        try:
            return self.std_record_hash
        except AttributeError:
            found = super().__hash__()
            object.__setattr__(self, _HASH, found)
            return found


def _keeping_hash[T](built: type[T], /) -> type[T]:
    parameters: tuple[object, ...] = getattr(built, "__parameters__", ())
    kept = new_class(
        "record",
        (
            _HashedOnce,
            GenericAlias(built, parameters) if parameters else built,
        ),
        exec_body=methodcaller("update", {"__slots__": (_HASH,)}),
    )
    return cast("type[T]", update_wrapper(kept, built, updated=()))


def _recorded[T](
    cls: type[T], /, *, unknown: Literal["forbid", "ignore"]
) -> type[T]:
    built = dataclass(frozen=True, slots=True, kw_only=True)(cls)
    hashed = issubclass(built, Hashable) and not issubclass(built, _HashedOnce)
    return configured(
        _keeping_hash(built) if hashed else built, config={"extra": unknown}
    )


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
