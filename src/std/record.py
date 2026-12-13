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
    dataclass_transform,
    final,
    get_args,
    get_origin,
)
from weakref import WeakSet

from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    FrozenOrderedSet,
    OrderedSet,
)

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


@final
class _Scope:
    __slots__: Final = ("aliases", "known", "parameters")

    def __init__(
        self,
        *,
        known: Mapping[str, type],
        aliases: OrderedSet[TypeAliasType],
        parameters: OrderedSet[object],
    ) -> None:
        self.known: Final = known
        self.aliases: Final = aliases
        self.parameters: Final = parameters


def _within(scope: _Scope, *, alias: TypeAliasType) -> _Scope:
    return _Scope(
        known=scope.known,
        aliases=scope.aliases | FrozenOrderedSet((alias,)),
        parameters=scope.parameters | FrozenOrderedSet(alias.__type_params__),
    )


def _verdict_of_all(held: Iterable[object], *, scope: _Scope) -> _Verdict:
    verdicts = FrozenList(
        _verdict(each, scope=scope) for each in held if each is not Ellipsis
    )
    refused = (each for each in verdicts if isinstance(each, _Refused))
    waiting = _Waiting.UNRESOLVED if _Waiting.UNRESOLVED in verdicts else None
    return next(refused, waiting)


def _resolved(reference: ForwardRef, *, scope: _Scope) -> _Verdict:
    held: object = reference.evaluate(
        locals=scope.known, format=Format.FORWARDREF
    )
    if isinstance(held, ForwardRef):
        return _Waiting.UNRESOLVED
    return _verdict(held, scope=scope)


def _aliased(alias: TypeAliasType, *, scope: _Scope) -> _Verdict:
    if alias in scope.aliases:
        return None
    value: object = call_evaluate_function(
        alias.evaluate_value, Format.FORWARDREF
    )
    return _verdict(value, scope=_within(scope, alias=alias))


def _parameterized(held: object, *, scope: _Scope) -> _Verdict:
    origin: object = get_origin(held)
    arguments: tuple[object, ...] = get_args(held)
    match origin:
        case None:
            held_class = isinstance(held, type) and _accepted(held)
            return None if held_class else _Refused(held)
        case TypeAliasType():
            return _verdict_of_all(chain((origin,), arguments), scope=scope)
        case _ if origin is Annotated:
            first, *_ = arguments
            return _verdict(first, scope=scope)
        case _ if origin is Literal:
            return None
        case _ if origin is UnionType or (
            isinstance(origin, type) and _accepted(origin)
        ):
            return _verdict_of_all(arguments, scope=scope)
        case _:
            return _Refused(held)


def _verdict(held: object, *, scope: _Scope) -> _Verdict:
    match held:
        case ForwardRef():
            return _resolved(held, scope=scope)
        case TypeAliasType():
            return _aliased(held, scope=scope)
        case _ if held is None or held is Never:
            return None
        case _ if any(held is each for each in scope.parameters):
            return None
        case _:
            return _parameterized(held, scope=scope)


def _shown(held: object) -> str:
    return held.__qualname__ if isinstance(held, type) else repr(held)


def _refusal(cls: type, *, name: str, verdict: _Refused) -> TypeError:
    _records.discard(cls)
    _unresolved.discard(cls)
    held = _shown(verdict.held)
    return TypeError(
        f"record {cls.__qualname__} field {name} holds {held}, which can change"
    )


def _checked(cls: type, *, known: Mapping[str, type]) -> bool:
    declared = FrozenOrderedSet(each.name for each in fields(cls))
    scope = _Scope(
        known=known,
        aliases=FrozenOrderedSet(),
        parameters=FrozenOrderedSet(cls.__type_params__),
    )
    verdicts = FrozenList(
        (name, _verdict(held, scope=scope))
        for name, held in get_annotations(cls, format=Format.FORWARDREF).items()
        if name in declared
    )
    for name, verdict in verdicts:
        if isinstance(verdict, _Refused):
            raise _refusal(cls, name=name, verdict=verdict)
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
