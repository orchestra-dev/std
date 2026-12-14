from collections.abc import Callable, Iterable
from typing import Final, Never, NoReturn, get_args

from hypothesis import strategies
from hypothesis.errors import HypothesisException

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.result import Err, Ok, Result, catching, raised

_UNINHABITED: Final[frozenset[object]] = frozenset({Never, NoReturn})


def _call_hypothesis[T, *Args](
    build: Callable[[*Args], T], /, *args: *Args
) -> T:
    return raised(catching(HypothesisException)(build)(*args))


def _strategy_for(requested: type[object]) -> strategies.SearchStrategy[object]:
    if requested in _UNINHABITED:
        return _call_hypothesis(strategies.nothing)
    return _call_hypothesis(strategies.from_type, requested)


def _payloads(
    requested: object,
) -> tuple[strategies.SearchStrategy[object], ...]:
    arguments: tuple[type[object], ...] = get_args(requested)
    return tuple(_strategy_for(argument) for argument in arguments) or (
        _call_hypothesis(strategies.none),
        _call_hypothesis(strategies.none),
    )


def _lists(requested: object) -> strategies.SearchStrategy[FrozenList[object]]:
    item, *_ = _payloads(requested)
    return _call_hypothesis(strategies.lists, item).map(FrozenList)


def _is_hashable(item: object) -> bool:
    try:
        _ = hash(item)
    except TypeError:
        return False
    return True


def _ordered_set(items: Iterable[object]) -> FrozenOrderedSet[object]:
    return FrozenOrderedSet(filter(_is_hashable, items))


def _ordered_dict(
    entries: Iterable[tuple[object, object]],
) -> FrozenOrderedDict[object, object]:
    return FrozenOrderedDict(
        (key, value) for key, value in entries if _is_hashable(key)
    )


def _sets(
    requested: object,
) -> strategies.SearchStrategy[FrozenOrderedSet[object]]:
    item, *_ = _payloads(requested)
    return _call_hypothesis(strategies.lists, item).map(_ordered_set)


def _dicts(
    requested: object,
) -> strategies.SearchStrategy[FrozenOrderedDict[object, object]]:
    key, value = _payloads(requested)
    entries = _call_hypothesis(strategies.tuples, key, value)
    return _call_hypothesis(strategies.lists, entries).map(_ordered_dict)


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
    return _call_hypothesis(
        strategies.one_of, success.map(Ok), failure.map(Err)
    )


def register_strategies() -> None:
    _call_hypothesis(strategies.register_type_strategy, FrozenList, _lists)
    _call_hypothesis(strategies.register_type_strategy, FrozenOrderedSet, _sets)
    _call_hypothesis(
        strategies.register_type_strategy, FrozenOrderedDict, _dicts
    )
    _call_hypothesis(strategies.register_type_strategy, Ok, _successes)
    _call_hypothesis(strategies.register_type_strategy, Err, _failures)
    _call_hypothesis(strategies.register_type_strategy, Result, _results)
