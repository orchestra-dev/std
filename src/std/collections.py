import collections.abc
from abc import ABCMeta
from collections import Counter
from collections.abc import (
    Callable,
    Collection,
    ItemsView,
    Iterable,
    Iterator,
    KeysView,
    Mapping,
    Reversible,
    Sequence,
    ValuesView,
)
from functools import partial
from itertools import accumulate, chain, filterfalse, islice
from operator import contains
from types import GenericAlias
from typing import (
    Final,
    Never,
    Protocol,
    SupportsIndex,
    TypeIs,
    TypeVar,
    final,
    get_args,
    overload,
    override,
)

from std._pipeline_entry import shift_input

type CoreSchema = Mapping[str, object]


class SchemaHandler(Protocol):
    def __call__(self, source: object, /) -> CoreSchema: ...
    def resolve_ref_schema(self, schema: CoreSchema, /) -> CoreSchema: ...


type Shape = type[tuple[object, ...] | dict[object, object]]


def _parameterized(shape: Shape, *, arguments: Sequence[object]) -> object:
    match arguments:
        case ():
            return shape
        case (item,):
            return GenericAlias(shape, (item, ...))
        case _:
            return GenericAlias(shape, tuple(arguments))


def _list_schema(source: object, handler: SchemaHandler, /) -> CoreSchema:
    return _schema(source, handler=handler, read=FrozenList, shape=tuple)


def _set_schema(source: object, handler: SchemaHandler, /) -> CoreSchema:
    return _schema(source, handler=handler, read=FrozenOrderedSet, shape=tuple)


def _dict_schema(source: object, handler: SchemaHandler, /) -> CoreSchema:
    return _schema(
        source, handler=handler, read=FrozenOrderedDict.of, shape=dict
    )


def _schema(
    source: object,
    /,
    *,
    handler: SchemaHandler,
    read: Callable[[Never], object],
    shape: Shape,
) -> CoreSchema:
    inner = handler(_parameterized(shape, arguments=get_args(source)))
    return {
        "type": "function-after",
        "function": {"type": "no-info", "function": read},
        "schema": inner,
        "serialization": {
            "type": "function-plain",
            "function": shape,
            "info_arg": False,
            "return_schema": inner,
        },
    }


class OrderedCollection[T](Reversible[T], Collection[T], metaclass=ABCMeta):
    __slots__: Sequence[str] = ()

    __rshift__: Final = shift_input


class OrderedSequence[T](Sequence[T], OrderedCollection[T], metaclass=ABCMeta):
    __slots__: Sequence[str] = ()


class OrderedSet[T](
    collections.abc.Set[T], OrderedCollection[T], metaclass=ABCMeta
):
    __slots__: Sequence[str] = ()

    @override
    def __and__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        return FrozenOrderedSet(filter(partial(contains, other), self))

    @override
    def __or__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return FrozenOrderedSet(chain(self, other))

    @override
    def __sub__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        return FrozenOrderedSet(filterfalse(partial(contains, other), self))

    @override
    def __xor__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return FrozenOrderedSet(
            chain(
                filterfalse(partial(contains, other), self),
                filterfalse(partial(contains, self), other),
            )
        )


class OrderedMapping[K, V](
    Mapping[K, V], OrderedCollection[K], metaclass=ABCMeta
):
    __slots__: Sequence[str] = ()

    @override
    def keys(self) -> OrderedKeysView[K]:
        return OrderedKeysView(self)

    @override
    def values(self) -> OrderedValuesView[V]:
        return OrderedValuesView(self)

    @override
    def items(self) -> OrderedItemsView[K, V]:
        return OrderedItemsView(self)


class OrderedKeysView[K](OrderedSet[K], KeysView[K]):
    @override
    def __reversed__(self) -> Iterator[K]:
        return reversed(FrozenList(self))


class OrderedValuesView[V](OrderedCollection[V], ValuesView[V]):
    def __init__[K](self, mapping: Mapping[K, V], /) -> None:
        super().__init__(mapping)
        self._native: Final[Iterable[V] | None] = (
            mapping.values() if isinstance(mapping, frozendict) else None
        )

    @override
    def __iter__(self) -> Iterator[V]:
        native = self._native
        return iter(native) if native is not None else super().__iter__()

    @override
    def __reversed__(self) -> Iterator[V]:
        return reversed(FrozenList(self))


_K = TypeVar("_K")
_V_co = TypeVar("_V_co", covariant=True)


class OrderedItemsView(OrderedSet[tuple[_K, _V_co]], ItemsView[_K, _V_co]):
    def __init__(self, mapping: Mapping[_K, _V_co], /) -> None:
        super().__init__(mapping)
        self._native: Final[Iterable[tuple[_K, _V_co]] | None] = (
            mapping.items() if isinstance(mapping, frozendict) else None
        )

    @override
    def __iter__(self) -> Iterator[tuple[_K, _V_co]]:
        native = self._native
        return iter(native) if native is not None else super().__iter__()

    @override
    def __reversed__(self) -> Iterator[tuple[_K, _V_co]]:
        return reversed(FrozenList(self))


@final
class FrozenList[T](tuple[T, ...], OrderedSequence[T]):
    __slots__: Sequence[str] = ()

    @override
    def __add__[S](self, other: tuple[S, ...]) -> FrozenList[T | S]:
        return FrozenList((*self, *other))

    @override
    def __mul__(self, count: SupportsIndex) -> FrozenList[T]:
        return FrozenList(super().__mul__(count))

    @override
    def __rmul__(self, count: SupportsIndex) -> FrozenList[T]:
        return FrozenList(super().__rmul__(count))

    @overload
    def __getitem__(self, index: SupportsIndex) -> T: ...
    @overload
    def __getitem__(self, index: slice) -> FrozenList[T]: ...
    @override
    def __getitem__(self, index: SupportsIndex | slice) -> T | FrozenList[T]:
        if isinstance(index, slice):
            return FrozenList(super().__getitem__(index))
        return super().__getitem__(index)

    @override
    def __repr__(self) -> str:
        return f"FrozenList({super().__repr__()})"

    __get_pydantic_core_schema__: Final = staticmethod(_list_schema)


@final
class FrozenOrderedSet[T](OrderedSet[T]):
    __slots__: Sequence[str] = ("_hashed", "_items")

    def __init__(self, items: Iterable[T] = ()) -> None:
        self._items: Final[KeysView[T]] = frozendict.fromkeys(items).keys()
        self._hashed: int | None = None

    @override
    def __contains__(self, item: object) -> bool:
        return item in self._items

    @override
    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[T]:
        return reversed(FrozenList(self._items))

    @override
    def __len__(self) -> int:
        return len(self._items)

    @override
    def __eq__(self, other: object) -> bool:
        if _is_frozen_set(other):
            return self._items == other._items
        return super().__eq__(other)

    @override
    def __le__(self, other: collections.abc.Set[object]) -> bool:
        if isinstance(other, FrozenOrderedSet):
            return self._items <= other._items
        return super().__le__(other)

    @override
    def isdisjoint(self, other: Iterable[object]) -> bool:
        return self._items.isdisjoint(other)

    @override
    def __reduce__(self) -> tuple[type[FrozenOrderedSet[T]], tuple[object]]:
        return FrozenOrderedSet, (FrozenList(self._items),)

    @override
    def __and__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        held = other._items if isinstance(other, FrozenOrderedSet) else other
        return FrozenOrderedSet(filter(partial(contains, held), self._items))

    @override
    def __sub__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        held = other._items if isinstance(other, FrozenOrderedSet) else other
        return FrozenOrderedSet(
            filterfalse(partial(contains, held), self._items)
        )

    @override
    def __hash__(self) -> int:
        kept = self._hashed
        return (
            kept
            if kept is not None
            else self._kept(hash(frozenset(self._items)))
        )

    def _kept(self, found: int) -> int:
        self._hashed = found
        return found

    @override
    def __repr__(self) -> str:
        return f"FrozenOrderedSet({list(self._items)!r})"

    __get_pydantic_core_schema__: Final = staticmethod(_set_schema)


def _is_frozen_set(value: object, /) -> TypeIs[FrozenOrderedSet[object]]:
    return type(value) is FrozenOrderedSet


@final
class FrozenOrderedDict[K, V](OrderedMapping[K, V]):
    __slots__: Sequence[str] = ("_items",)

    def __init__(self, items: Iterable[tuple[K, V]] = ()) -> None:
        self._items: Final[Mapping[K, V]] = frozendict() | dict(items)

    @staticmethod
    def of[L, W](mapping: Mapping[L, W], /) -> FrozenOrderedDict[L, W]:
        if _is_frozen(mapping):
            return mapping
        return FrozenOrderedDict(mapping.items())

    @override
    def __getitem__(self, key: K) -> V:
        return self._items[key]

    @overload
    def get(self, key: K, /) -> V | None: ...
    @overload
    def get(self, key: K, default: V, /) -> V: ...
    @overload
    def get[D](self, key: K, default: D, /) -> V | D: ...
    @override
    def get(self, key: K, default: object = None, /) -> object:
        return self._items.get(key, default)

    @override
    def __contains__(self, key: object) -> bool:
        return key in self._items

    @override
    def keys(self) -> OrderedKeysView[K]:
        return OrderedKeysView(self._items)

    @override
    def values(self) -> OrderedValuesView[V]:
        return OrderedValuesView(self._items)

    @override
    def items(self) -> OrderedItemsView[K, V]:
        return OrderedItemsView(self._items)

    @override
    def __iter__(self) -> Iterator[K]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[K]:
        return reversed(FrozenList(self._items))

    @override
    def __len__(self) -> int:
        return len(self._items)

    @override
    def __eq__(self, other: object) -> bool:
        if _is_frozen_dict(other):
            return self._items == other._items
        return super().__eq__(other)

    @override
    def __hash__(self) -> int:
        return hash(self._items)

    def __or__[L, W](
        self, other: Mapping[L, W]
    ) -> FrozenOrderedDict[K | L, V | W]:
        added = other._items if isinstance(other, FrozenOrderedDict) else other
        return FrozenOrderedDict.of({**self._items, **added})

    @override
    def __repr__(self) -> str:
        return f"FrozenOrderedDict({dict(self._items)!r})"

    __get_pydantic_core_schema__: Final = staticmethod(_dict_schema)


def _is_frozen[K, V](
    mapping: Mapping[K, V], /
) -> TypeIs[FrozenOrderedDict[K, V]]:
    return type(mapping) is FrozenOrderedDict


def _is_frozen_dict(
    value: object, /
) -> TypeIs[FrozenOrderedDict[object, object]]:
    return isinstance(value, FrozenOrderedDict)


def tally[T](items: Iterable[T], /) -> FrozenOrderedDict[T, int]:
    return FrozenOrderedDict.of(Counter(items))


def grouped[T, K](
    items: Iterable[T], /, *, by: Callable[[T], K]
) -> FrozenOrderedDict[K, FrozenList[T]]:
    groups = dict[K, list[T]]()
    for item in items:
        groups.setdefault(by(item), []).append(item)
    return FrozenOrderedDict(
        (key, FrozenList(members)) for key, members in groups.items()
    )


def totals[T, K, N: (int, float)](
    items: Iterable[T], /, *, by: Callable[[T], K], of: Callable[[T], N]
) -> FrozenOrderedDict[K, N]:
    sums = dict[K, N]()
    for item in items:
        key = by(item)
        sums.update(((key, sums.get(key, 0) + of(item)),))
    return FrozenOrderedDict.of(sums)


def _duplicates[T](items: Iterable[T], /) -> Iterator[T]:
    seen = set[T]()
    reported = set[T]()
    for item in items:
        if item not in seen:
            seen.add(item)
        elif item not in reported:
            reported.add(item)
            yield item


def duplicates[T](
    items: Iterable[T], /, *, at_most: int | None = None
) -> FrozenList[T]:
    return FrozenList(islice(_duplicates(items), at_most))


def scanned[T, A](
    items: Iterable[T], /, *, start: A, step: Callable[[A, T], A]
) -> FrozenList[A]:
    return FrozenList(accumulate(items, step, initial=start))
