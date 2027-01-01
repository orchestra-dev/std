from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from copy import deepcopy
from dataclasses import fields, is_dataclass
from typing import Final, Protocol, cast

from std.collections import FrozenList

type _Factory = Callable[[Iterable[tuple[str, object]]], object]
type _Rebuilt = Callable[[Iterable[object]], object]
type _Defaulted = Callable[[object, Iterable[object]], object]
_ATOMIC: Final = frozenset((
    bool,
    bytes,
    complex,
    float,
    int,
    range,
    str,
    type,
    type(None),
))


class _Spread(Protocol):
    def __call__(self, *items: object) -> object: ...


def _sequence(value: Sequence[object], factory: _Factory, /) -> object:
    kind = cast("object", type(value))
    items = [_plain(item, factory) for item in value]
    if kind is tuple:
        return tuple(items)
    if kind is list:
        return items
    if hasattr(value, "_fields"):
        return cast("_Spread", kind)(*items)
    return cast("_Rebuilt", kind)(iter(items))


def _mapping(value: Mapping[object, object], factory: _Factory, /) -> object:
    pairs = [
        (_plain(key, factory), _plain(item, factory))
        for key, item in value.items()
    ]
    if isinstance(value, defaultdict):
        return cast("_Defaulted", type(value))(value.default_factory, pairs)
    return cast("_Rebuilt", type(value))(pairs)


def _plain(value: object, factory: _Factory, /) -> object:
    if type(value) in _ATOMIC:
        return value
    if is_dataclass(value) and not isinstance(value, type):
        return factory([
            (
                item.name,
                _plain(cast("object", getattr(value, item.name)), factory),
            )
            for item in fields(value)
        ])
    match value:
        case FrozenList():
            return FrozenList(_plain(item, factory) for item in value)
        case tuple() | list():
            return _sequence(cast("Sequence[object]", value), factory)
        case dict() | frozendict():
            return _mapping(cast("Mapping[object, object]", value), factory)
        case _:
            return deepcopy(value)


def plain(value: object, /, *, dict_factory: _Factory = dict) -> object:
    if not is_dataclass(value) or isinstance(value, type):
        message = "asdict() should be called on dataclass instances"
        raise TypeError(message)
    return _plain(value, dict_factory)
