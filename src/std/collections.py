import collections.abc
from abc import ABCMeta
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
from itertools import accumulate, chain, filterfalse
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
    return _schema(source, handler=handler, read=FrozenList.of, shape=tuple)


def _set_schema(source: object, handler: SchemaHandler, /) -> CoreSchema:
    return _schema(
        source, handler=handler, read=FrozenOrderedSet.of, shape=tuple
    )


def _related_shape(arguments: Sequence[object], /) -> object:
    match arguments:
        case (key, value):
            return GenericAlias(
                dict, (key, GenericAlias(FrozenOrderedSet, (value,)))
            )
        case _:
            return dict


def _relation_of(
    mapping: Mapping[object, Iterable[object]], /
) -> Relation[object, object]:
    return Relation(source=_related(mapping))


def _relation_schema(source: object, handler: SchemaHandler, /) -> CoreSchema:
    return _schema(
        _related_shape(get_args(source)),
        handler=handler,
        read=_relation_of,
        shape=dict,
    )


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
        return FrozenOrderedSet.of(filter(partial(contains, other), self))

    @override
    def __or__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return FrozenOrderedSet.of(chain(self, other))

    @override
    def __sub__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        return FrozenOrderedSet.of(filterfalse(partial(contains, other), self))

    @override
    def __xor__[S](
        self, other: collections.abc.Set[S]
    ) -> FrozenOrderedSet[T | S]:
        return (
            FrozenOrderedSet.of(
                chain(
                    filterfalse(partial(contains, other), self),
                    filterfalse(partial(contains, self), other),
                )
            )
            if _is_set(other)
            else NotImplemented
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
        return reversed(FrozenList.of(self))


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
        return reversed(FrozenList.of(self))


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
        return reversed(FrozenList.of(self))


@final
class FrozenList[T](tuple[T, ...], OrderedSequence[T]):
    __slots__: Sequence[str] = ()

    @overload
    def __new__(cls) -> FrozenList[Never]: ...
    @overload
    def __new__(
        cls, *items: T, source: Iterable[T] | None = None
    ) -> FrozenList[T]: ...
    def __new__(
        cls, *items: T, source: Iterable[T] | None = None
    ) -> FrozenList[T] | FrozenList[Never]:
        return super().__new__(cls, source if source is not None else items)

    @staticmethod
    def of[S](items: Iterable[S], /) -> FrozenList[S]:
        if _is_frozen_list(items):
            return items
        return FrozenList(source=items)

    def __getnewargs__(self) -> tuple[T, ...]:
        return tuple(self)

    @override
    def __add__[S](self, other: tuple[S, ...]) -> FrozenList[T | S]:
        return FrozenList(*self, *other)

    @override
    def __mul__(self, count: SupportsIndex) -> FrozenList[T]:
        return FrozenList.of(super().__mul__(count))

    @override
    def __rmul__(self, count: SupportsIndex) -> FrozenList[T]:
        return FrozenList.of(super().__rmul__(count))

    @overload
    def __getitem__(self, index: SupportsIndex) -> T: ...
    @overload
    def __getitem__(self, index: slice) -> FrozenList[T]: ...
    @override
    def __getitem__(self, index: SupportsIndex | slice) -> T | FrozenList[T]:
        if isinstance(index, slice):
            return FrozenList.of(super().__getitem__(index))
        return super().__getitem__(index)

    @override
    def __repr__(self) -> str:
        return f"FrozenList({', '.join(map(repr, self))})"

    __get_pydantic_core_schema__: Final = staticmethod(_list_schema)


@final
class FrozenOrderedSet[T](OrderedSet[T]):
    __slots__: Sequence[str] = ("_hashed", "_items")

    def __init__(self, *items: T, source: Iterable[T] | None = None) -> None:
        self._items: Final[KeysView[T]] = frozendict.fromkeys(
            source if source is not None else items
        ).keys()
        self._hashed: int | None = None

    @override
    def __contains__(self, item: object) -> bool:
        return item in self._items

    @override
    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[T]:
        return reversed(FrozenList.of(self._items))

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

    @staticmethod
    def of[S](items: Iterable[S], /) -> FrozenOrderedSet[S]:
        if _is_frozen_set_of(items):
            return items
        return FrozenOrderedSet(source=items)

    @override
    def __reduce__(
        self,
    ) -> tuple[object, tuple[object]]:
        return FrozenOrderedSet[T].of, (FrozenList.of(self._items),)

    @override
    def __and__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        held = other._items if isinstance(other, FrozenOrderedSet) else other
        return FrozenOrderedSet.of(filter(partial(contains, held), self._items))

    @override
    def __sub__(
        self, other: collections.abc.Set[object]
    ) -> FrozenOrderedSet[T]:
        held = other._items if isinstance(other, FrozenOrderedSet) else other
        return FrozenOrderedSet.of(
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
        return f"FrozenOrderedSet({', '.join(map(repr, self._items))})"

    __get_pydantic_core_schema__: Final = staticmethod(_set_schema)


def _is_set(value: object, /) -> TypeIs[collections.abc.Set[object]]:
    return isinstance(value, collections.abc.Set)


def _is_frozen_list[T](items: Iterable[T], /) -> TypeIs[FrozenList[T]]:
    return type(items) is FrozenList


def _is_frozen_set_of[T](items: Iterable[T], /) -> TypeIs[FrozenOrderedSet[T]]:
    return type(items) is FrozenOrderedSet


def _is_frozen_set(value: object, /) -> TypeIs[FrozenOrderedSet[object]]:
    return type(value) is FrozenOrderedSet


@final
class FrozenOrderedDict[K, V](OrderedMapping[K, V]):
    __slots__: Sequence[str] = ("_items",)

    def __init__(
        self,
        *items: tuple[K, V],
        source: Mapping[K, V] | Iterable[tuple[K, V]] | None = None,
    ) -> None:
        self._items: Final[Mapping[K, V]] = frozendict() | dict(
            source if source is not None else items
        )

    @staticmethod
    def of[L, W](mapping: Mapping[L, W], /) -> FrozenOrderedDict[L, W]:
        if _is_frozen(mapping):
            return mapping
        return FrozenOrderedDict(source=mapping)

    @staticmethod
    def of_pairs[L, W](
        pairs: Iterable[tuple[L, W]], /
    ) -> FrozenOrderedDict[L, W]:
        return FrozenOrderedDict(source=pairs)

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
        return reversed(FrozenList.of(self._items))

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
        return f"FrozenOrderedDict.of({dict(self._items)!r})"

    __get_pydantic_core_schema__: Final = staticmethod(_dict_schema)


def _is_frozen[K, V](
    mapping: Mapping[K, V], /
) -> TypeIs[FrozenOrderedDict[K, V]]:
    return type(mapping) is FrozenOrderedDict


def _related[K, V](
    mapping: Mapping[K, Iterable[V]], /
) -> Iterator[tuple[K, V]]:
    return ((key, value) for key, values in mapping.items() for value in values)


@final
class Relation[K, V](OrderedMapping[K, FrozenOrderedSet[V]]):
    __slots__: Sequence[str] = ("_items",)

    def __init__(
        self, *pairs: tuple[K, V], source: Iterable[tuple[K, V]] | None = None
    ) -> None:
        groups = dict[K, list[V]]()
        for key, value in source if source is not None else pairs:
            groups.setdefault(key, []).append(value)
        self._items: Final[Mapping[K, FrozenOrderedSet[V]]] = frozendict() | {
            key: FrozenOrderedSet.of(members) for key, members in groups.items()
        }

    @staticmethod
    def of[L, W](pairs: Iterable[tuple[L, W]], /) -> Relation[L, W]:
        return Relation(source=pairs)

    def at(self, key: K, /) -> FrozenOrderedSet[V]:
        return self._items.get(key, _UNRELATED)

    def pairs(self) -> Iterator[tuple[K, V]]:
        return _related(self._items)

    @override
    def __getitem__(self, key: K) -> FrozenOrderedSet[V]:
        return self._items[key]

    @override
    def __contains__(self, key: object) -> bool:
        return key in self._items

    @override
    def values(self) -> OrderedValuesView[FrozenOrderedSet[V]]:
        return OrderedValuesView(self._items)

    @override
    def items(self) -> OrderedItemsView[K, FrozenOrderedSet[V]]:
        return OrderedItemsView(self._items)

    @override
    def __iter__(self) -> Iterator[K]:
        return iter(self._items)

    @override
    def __reversed__(self) -> Iterator[K]:
        return reversed(FrozenList.of(self._items))

    @override
    def __len__(self) -> int:
        return len(self._items)

    @override
    def __eq__(self, other: object) -> bool:
        if _is_any_relation(other):
            return self._items == other._items
        return super().__eq__(other)

    @override
    def __hash__(self) -> int:
        return hash(self._items)

    def including[L, W](
        self, pairs: Iterable[tuple[L, W]], /
    ) -> Relation[K | L, V | W]:
        return Relation.of(chain(self.pairs(), pairs))

    def without(
        self, pairs: Iterable[tuple[object, object]], /
    ) -> Relation[K, V]:
        removed = frozenset(pairs)
        return Relation.of(pair for pair in self.pairs() if pair not in removed)

    @override
    def __repr__(self) -> str:
        return f"Relation({', '.join(map(repr, self.pairs()))})"

    __get_pydantic_core_schema__: Final = staticmethod(_relation_schema)


_UNRELATED: Final = FrozenOrderedSet[Never]()


def _is_any_relation(value: object, /) -> TypeIs[Relation[object, object]]:
    return isinstance(value, Relation)


def inverted[K, V](relation: Mapping[K, Iterable[V]], /) -> Relation[V, K]:
    return Relation.of((value, key) for key, value in _related(relation))


def _is_frozen_dict(
    value: object, /
) -> TypeIs[FrozenOrderedDict[object, object]]:
    return isinstance(value, FrozenOrderedDict)


def scanned[T, A](
    items: Iterable[T], /, *, start: A, step: Callable[[A, T], A]
) -> FrozenList[A]:
    return FrozenList.of(accumulate(items, step, initial=start))
