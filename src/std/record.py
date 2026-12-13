from annotationlib import (
    Format,
    ForwardRef,
    call_evaluate_function,
    get_annotations,
)
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, fields
from datetime import date, time, timedelta
from decimal import Decimal
from enum import Enum, auto
from fractions import Fraction
from itertools import chain
from pathlib import PurePath
from types import NoneType, UnionType
from typing import (
    Annotated,
    Final,
    Literal,
    Never,
    TypeAliasType,
    TypeVar,
    dataclass_transform,
    final,
    get_args,
    get_origin,
)
from weakref import WeakSet

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet

_immutable: Final = (
    NoneType,
    bool,
    int,
    float,
    complex,
    str,
    bytes,
    range,
    PurePath,
    date,
    time,
    timedelta,
    Decimal,
    Fraction,
    Enum,
    BaseException,
    tuple,
    frozenset,
    frozendict,
    FrozenList,
    FrozenOrderedSet,
    FrozenOrderedDict,
)
_immutable_by_name: Final = frozenset({
    ("std.result", "Ok"),
    ("std.result", "Err"),
})
_records: Final[WeakSet[type]] = WeakSet()
_unresolved: Final[WeakSet[type]] = WeakSet()


class _Waiting(Enum):
    UNRESOLVED = auto()


@final
class _Refused:
    __slots__: Final = ("held",)

    def __init__(self, held: object, /) -> None:
        self.held: Final = held


type _Verdict = _Refused | _Waiting | None


def _accepted(cls: type) -> bool:
    named = (cls.__module__, cls.__qualname__)
    return (
        cls in _records
        or named in _immutable_by_name
        or issubclass(cls, _immutable)
    )


def _verdict_of_all(
    held: Iterable[object],
    *,
    known: Mapping[str, type],
    aliases: frozenset[TypeAliasType],
) -> _Verdict:
    verdicts = FrozenList(
        _verdict(each, known=known, aliases=aliases)
        for each in held
        if each is not Ellipsis
    )
    refused = (each for each in verdicts if isinstance(each, _Refused))
    waiting = _Waiting.UNRESOLVED if _Waiting.UNRESOLVED in verdicts else None
    return next(refused, waiting)


def _resolved(
    reference: ForwardRef,
    *,
    known: Mapping[str, type],
    aliases: frozenset[TypeAliasType],
) -> _Verdict:
    held: object = reference.evaluate(locals=known, format=Format.FORWARDREF)
    if isinstance(held, ForwardRef):
        return _Waiting.UNRESOLVED
    return _verdict(held, known=known, aliases=aliases)


def _verdict(
    held: object,
    *,
    known: Mapping[str, type],
    aliases: frozenset[TypeAliasType],
) -> _Verdict:
    origin = get_origin(held)
    arguments: tuple[object, ...] = get_args(held)
    match held:
        case ForwardRef():
            return _resolved(held, known=known, aliases=aliases)
        case TypeVar():
            return None
        case _ if held is None or held is Never:
            return None
        case TypeAliasType() if held in aliases:
            return None
        case TypeAliasType():
            value: object = call_evaluate_function(
                held.evaluate_value, Format.FORWARDREF
            )
            return _verdict(value, known=known, aliases=aliases | {held})
        case _ if origin is Annotated:
            return _verdict(arguments[0], known=known, aliases=aliases)
        case _ if origin is Literal:
            return None
        case _ if origin is UnionType:
            return _verdict_of_all(arguments, known=known, aliases=aliases)
        case _ if isinstance(origin, TypeAliasType):
            return _verdict_of_all(
                chain((origin,), arguments), known=known, aliases=aliases
            )
        case _ if isinstance(origin, type) and _accepted(origin):
            return _verdict_of_all(arguments, known=known, aliases=aliases)
        case type() if origin is None and _accepted(held):
            return None
        case _:
            return _Refused(held)


def _shown(held: object) -> str:
    return held.__qualname__ if isinstance(held, type) else repr(held)


def _checked(cls: type, *, known: Mapping[str, type]) -> bool:
    annotations = get_annotations(cls, format=Format.FORWARDREF)
    declared = FrozenList(
        each.name for each in fields(cls) if each.name in annotations
    )
    verdicts = FrozenList(
        (name, _verdict(annotations[name], known=known, aliases=frozenset()))
        for name in declared
    )
    for name, verdict in verdicts:
        if isinstance(verdict, _Refused):
            _records.discard(cls)
            _unresolved.discard(cls)
            message = (
                f"record {cls.__qualname__} field {name} holds"
                f" {_shown(verdict.held)}, which can change"
            )
            raise TypeError(message)
    return all(verdict is None for _, verdict in verdicts)


def _known_to(cls: type, *, defined: type) -> Mapping[str, type]:
    same = cls.__module__ == defined.__module__
    return {defined.__name__: defined} if same else {}


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(field,)
)
def record[T](cls: type[T]) -> type[T]:
    made = dataclass(frozen=True, slots=True, kw_only=True)(cls)
    _records.add(made)
    complete = _checked(made, known=_known_to(made, defined=made))
    for waiting in FrozenList(_unresolved):
        if _checked(waiting, known=_known_to(waiting, defined=made)):
            _unresolved.discard(waiting)
    if not complete:
        _unresolved.add(made)
    return made


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    return dataclass(slots=True, kw_only=True)(cls)
