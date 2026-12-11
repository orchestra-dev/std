from typing import final
lazy from collections.abc import Callable, Iterable, Iterator

from std.collections import FrozenList
from std.record import record


@final
@record
class Ok[T]:
    value: T


@final
@record
class Err[E]:
    error: E


type Result[T, E] = Ok[T] | Err[E]


def _through_failure[T, E](
    found: Iterable[Result[T, E]],
) -> Iterator[Result[T, E]]:
    for item in found:
        yield item
        if isinstance(item, Err):
            return


def collected[T, E](found: Iterable[Result[T, E]]) -> Result[FrozenList[T], E]:
    items = FrozenList(_through_failure(found))
    match next(reversed(items), None):
        case Err() as failure:
            return failure
        case _:
            return Ok(
                value=FrozenList(
                    item.value for item in items if isinstance(item, Ok)
                )
            )


def mapped[T, U, E](
    result: Result[T, E], *, change: Callable[[T], U]
) -> Result[U, E]:
    match result:
        case Ok(value=value):
            return Ok(value=change(value))
        case failure:
            return failure


def chained[T, U, E](
    result: Result[T, E], *, step: Callable[[T], Result[U, E]]
) -> Result[U, E]:
    match result:
        case Ok(value=value):
            return step(value)
        case failure:
            return failure


def recovered[T, E, F](
    result: Result[T, E], *, handle: Callable[[E], Result[T, F]]
) -> Result[T, F]:
    match result:
        case Err(error=error):
            return handle(error)
        case success:
            return success


@final
@record
class Partition[T, E]:
    values: FrozenList[T]
    errors: FrozenList[E]


def partitioned[T, E](found: Iterable[Result[T, E]]) -> Partition[T, E]:
    items = FrozenList(found)
    return Partition(
        values=FrozenList(item.value for item in items if isinstance(item, Ok)),
        errors=FrozenList(
            item.error for item in items if isinstance(item, Err)
        ),
    )
