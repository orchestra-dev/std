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
from itertools import accumulate
from types import GenericAlias
from typing import (
    Final,
    Never,
    Protocol,
    SupportsIndex,
    final,
    get_args,
    overload,
    override,
)

type CoreSchema = Mapping[str, object]


class SchemaHandler(Protocol):
    def __call__(self, source: object, /) -> CoreSchema: ...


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


class Membership[T](Protocol):
    def __contains__(self, value: T, /) -> bool: ...


class ReadableCollection[T](Protocol):
    def __iter__(self) -> Iterator[T]: ...

    def __len__(self) -> int: ...


class ReadableSequence[T](ReadableCollection[T], Protocol):
    @overload
    def __getitem__(self, index: int, /) -> T: ...
    @overload
    def __getitem__(self, index: slice, /) -> ReadableSequence[T]: ...


class ReadableMapping[K, V](ReadableCollection[K], Protocol):
    def __getitem__(self, key: K, /) -> V: ...

    def __contains__(self, key: object, /) -> bool: ...

    @overload
    def get(self, key: K, /) -> V | None: ...
    @overload
    def get[D](self, key: K, _default: D, /) -> V | D: ...

    def keys(self) -> ReadableCollection[K]: ...

    def items(self) -> ReadableCollection[tuple[K, V]]: ...

    def values(self) -> ReadableCollection[V]: ...


class OrderedCollection[T](Reversible[T], Collection[T], metaclass=ABCMeta):
    __slots__: Sequence[str] = ()


class OrderedSequence[T](Sequence[T], OrderedCollection[T], metaclass=ABCMeta):
    __slots__: Sequence[str] = ()


class OrderedSet[T](
    collections.abc.Set[T], OrderedCollection[T], metaclass=ABCMeta
):
    __slots__: Sequence[str] = ()

    def unordered_hash(self) -> int:
        return self._hash()

    @override
    def __and__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        return FrozenOrderedSet(item for item in self if item in other)

    @override
    def __or__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return FrozenOrderedSet((*self, *other))

    @override
    def __sub__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        return FrozenOrderedSet(item for item in self if item not in other)

    @override
    def __xor__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return FrozenOrderedSet((
            *(item for item in self if item not in other),
            *(item for item in other if item not in self),
        ))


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
    @override
    def __reversed__(self) -> Iterator[V]:
        return reversed(FrozenList(self))


class OrderedItemsView[K, V](OrderedSet[tuple[K, V]], ItemsView[K, V]):
    @override
    def __reversed__(self) -> Iterator[tuple[K, V]]:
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
    __slots__: Sequence[str] = ("_items",)

    def __init__(self, items: Iterable[T] = ()) -> None:
        self._items: Final[frozendict[T, None]] = frozendict.fromkeys(items)

    @override
    def __contains__(self, item: object) -> bool:
        return item in self._items

    @override
    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[T]:
        return reversed(self._items)

    @override
    def __len__(self) -> int:
        return len(self._items)

    @override
    def __hash__(self) -> int:
        return self._hash()

    @override
    def __repr__(self) -> str:
        return f"FrozenOrderedSet({list(self._items)!r})"

    __get_pydantic_core_schema__: Final = staticmethod(_set_schema)


@final
class FrozenOrderedDict[K, V](OrderedMapping[K, V]):
    __slots__: Sequence[str] = ("_items",)

    def __init__(self, items: Iterable[tuple[K, V]] = ()) -> None:
        self._items: Final[frozendict[K, V]] = frozendict() | dict(items)

    @staticmethod
    def of[L, W](mapping: Mapping[L, W], /) -> FrozenOrderedDict[L, W]:
        return FrozenOrderedDict(mapping.items())

    @override
    def __getitem__(self, key: K) -> V:
        return self._items[key]

    @override
    def __iter__(self) -> Iterator[K]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[K]:
        return reversed(self._items)

    @override
    def __len__(self) -> int:
        return len(self._items)

    @override
    def __hash__(self) -> int:
        return self.items().unordered_hash()

    def __or__[L, W](
        self, other: Mapping[L, W]
    ) -> FrozenOrderedDict[K | L, V | W]:
        return FrozenOrderedDict.of({**self._items, **other})

    @override
    def __repr__(self) -> str:
        return f"FrozenOrderedDict({dict(self._items)!r})"

    __get_pydantic_core_schema__: Final = staticmethod(_dict_schema)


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


def duplicates[T](items: Iterable[T], /) -> FrozenList[T]:
    seen = set[T]()
    repeated = dict[T, None]()
    for item in items:
        if item in seen:
            repeated.setdefault(item)
        seen.add(item)
    return FrozenList(repeated)


def scanned[T, A](
    items: Iterable[T], /, *, start: A, step: Callable[[A, T], A]
) -> FrozenList[A]:
    return FrozenList(accumulate(items, step, initial=start))
