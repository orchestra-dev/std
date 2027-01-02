from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from copy import deepcopy
from dataclasses import fields, is_dataclass, replace
from typing import Final, Protocol, cast

from std.collections import FrozenList

type _Factory = Callable[[Iterable[tuple[str, object]]], object]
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


def _spread(kind: _Spread, items: Sequence[object], /) -> object:
    return kind(*items)


def _sequence(value: Sequence[object], factory: _Factory, /) -> object:
    kind = cast("object", type(value))
    items = [_plain(item, factory) for item in value]
    if hasattr(value, "_fields"):
        return _spread(cast("_Spread", kind), items)
    return cast("Callable[[Iterable[object]], object]", kind)(iter(items))


def _mapping(value: Mapping[object, object], factory: _Factory, /) -> object:
    pairs = [
        (_plain(key, factory), _plain(item, factory))
        for key, item in value.items()
    ]
    if isinstance(value, defaultdict):
        return cast(
            "Callable[[object, Iterable[object]], object]", type(value)
        )(value.default_factory, pairs)
    return cast("Callable[[Iterable[object]], object]", type(value))(pairs)


def _plain(value: object, factory: _Factory, /) -> object:
    if type(value) in _ATOMIC:
        return value
    if is_dataclass(value) and not isinstance(value, type):
        held = (
            (item.name, cast("object", getattr(value, item.name)))
            for item in fields(value)
        )
        return factory([(name, _plain(part, factory)) for name, part in held])
    match value:
        case FrozenList():
            return FrozenList.of(_plain(item, factory) for item in value)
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


rebuilt: Final = replace
