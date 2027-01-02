from collections.abc import Iterable, Iterator
from typing import Final, Never, NoReturn, get_args

from hypothesis import strategies

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.result import Err, Ok, Result

_UNINHABITED: Final[frozenset[object]] = frozenset({Never, NoReturn})


def _strategy_for(requested: type[object]) -> strategies.SearchStrategy[object]:
    if requested in _UNINHABITED:
        return strategies.nothing()
    return strategies.from_type(requested)


def _payloads(
    requested: object,
) -> tuple[strategies.SearchStrategy[object], ...]:
    arguments: tuple[type[object], ...] = get_args(requested)
    return tuple(_strategy_for(argument) for argument in arguments) or (
        strategies.none(),
        strategies.none(),
    )


def _lists(requested: object) -> strategies.SearchStrategy[FrozenList[object]]:
    item, *_ = _payloads(requested)
    return strategies.lists(item).map(FrozenList.of)


def _is_hashable(item: object) -> bool:
    try:
        _ = hash(item)
    except TypeError:
        return False
    return True


def _ordered_set(items: Iterable[object]) -> FrozenOrderedSet[object]:
    return FrozenOrderedSet.of(filter(_is_hashable, items))


def _hashable(
    entries: Iterable[tuple[object, object]],
) -> Iterator[tuple[object, object]]:
    return ((key, value) for key, value in entries if _is_hashable(key))


def _ordered_dict(
    entries: Iterable[tuple[object, object]],
) -> FrozenOrderedDict[object, object]:
    return FrozenOrderedDict.of_pairs(_hashable(entries))


def _sets(
    requested: object,
) -> strategies.SearchStrategy[FrozenOrderedSet[object]]:
    item, *_ = _payloads(requested)
    return strategies.lists(item).map(_ordered_set)


def _dicts(
    requested: object,
) -> strategies.SearchStrategy[FrozenOrderedDict[object, object]]:
    key, value = _payloads(requested)
    entries = strategies.tuples(key, value)
    return strategies.lists(entries).map(_ordered_dict)


def _successes(requested: object) -> strategies.SearchStrategy[Ok[object]]:
    item, *_ = _payloads(requested)
    return item.map(Ok)


def _failures(requested: object) -> strategies.SearchStrategy[Err[object]]:
    item, *_ = _payloads(requested)
    return item.map(Err)


def _results(
    requested: object,
) -> strategies.SearchStrategy[Result[object, object]]:
    success, failure = _payloads(requested)
    return strategies.one_of(success.map(Ok), failure.map(Err))


def register_strategies() -> None:
    strategies.register_type_strategy(FrozenList, _lists)
    strategies.register_type_strategy(FrozenOrderedSet, _sets)
    strategies.register_type_strategy(FrozenOrderedDict, _dicts)
    strategies.register_type_strategy(Ok, _successes)
    strategies.register_type_strategy(Err, _failures)
    strategies.register_type_strategy(Result, _results)
