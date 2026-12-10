from dataclasses import dataclass
from typing import assert_never, final
lazy from collections.abc import Callable, Iterable, Iterator

from standards_runtime.collections import FrozenList


@final
@dataclass(frozen=True, slots=True, kw_only=True)
class Ok[T]:
    value: T


@final
@dataclass(frozen=True, slots=True, kw_only=True)
class Err[E]:
    error: E


type Result[T, E] = Ok[T] | Err[E]


def bound[T, U, E](
    result: Result[T, E], *, then: Callable[[T], Result[U, E]]
) -> Result[U, E]:
    match result:
        case Ok(value=value):
            return then(value)
        case Err():
            return result
        case _:
            assert_never(result)


def mapped[T, U, E](
    result: Result[T, E], *, change: Callable[[T], U]
) -> Result[U, E]:
    return bound(result, then=lambda value: Ok(value=change(value)))


def through_failure[T, E](
    found: Iterable[Result[T, E]],
) -> Iterator[Result[T, E]]:
    for item in found:
        yield item
        if isinstance(item, Err):
            return


def collected[T, E](
    found: Iterable[Result[T, E]],
) -> Result[FrozenList[T], E]:
    items = FrozenList(through_failure(found))
    match next(reversed(items), None):
        case Err() as failure:
            return failure
        case _:
            return Ok(
                value=FrozenList(
                    item.value for item in items if isinstance(item, Ok)
                )
            )
