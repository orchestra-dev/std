from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
from dataclasses import fields, is_dataclass
from typing import Final, cast

from std.collections import FrozenList

type _Factory = Callable[[Iterable[tuple[str, object]]], object]
type _Built = Callable[..., object]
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


def _sequence(value: tuple[object, ...], factory: _Factory, /) -> object:
    kind = type(value)
    items = [_plain(item, factory) for item in value]
    if kind is tuple:
        return tuple(items)
    if isinstance(value, FrozenList):
        return tuple[object, ...].__new__(kind, items)
    if hasattr(value, "_fields"):
        return cast("_Built", kind)(*items)
    return cast("_Built", kind)(iter(items))


def _listed(value: list[object], factory: _Factory, /) -> object:
    items = [_plain(item, factory) for item in value]
    return items if type(value) is list else cast("_Built", type(value))(items)


def _mapping(value: Mapping[object, object], factory: _Factory, /) -> object:
    kind = cast("_Built", type(value))
    pairs = [
        (_plain(key, factory), _plain(item, factory))
        for key, item in value.items()
    ]
    if isinstance(value, defaultdict):
        return kind(value.default_factory, pairs)
    return kind(pairs)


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
    if isinstance(value, tuple):
        return _sequence(cast("tuple[object, ...]", value), factory)
    if isinstance(value, (dict, frozendict)):
        return _mapping(cast("Mapping[object, object]", value), factory)
    if isinstance(value, list):
        return _listed(cast("list[object]", value), factory)
    return deepcopy(value)


def plain(value: object, /, *, dict_factory: _Factory = dict) -> object:
    if not is_dataclass(value) or isinstance(value, type):
        message = "asdict() should be called on dataclass instances"
        raise TypeError(message)
    return _plain(value, dict_factory)
