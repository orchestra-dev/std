from typing import final
lazy from collections.abc import Iterable, Iterator

from standards_runtime.collections import FrozenList
from standards_runtime.records import record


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
