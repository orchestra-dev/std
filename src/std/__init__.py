from collections.abc import Callable, Collection
from functools import cache
from typing import TypeIs

from std._pipeline_entry import register_input
from std._steps import TakesSettings
lazy from std.effect import settled
lazy from std.result import Result
lazy from std.stream import streamed


@cache
def _declines(kind: type[object], /) -> bool:
    return issubclass(kind, TakesSettings) or not issubclass(kind, Callable)


def _takes[T, U](
    step: Callable[[T], U] | object,
    /,
) -> TypeIs[Callable[[T], U]]:
    return not _declines(type(step))


@register_input
def _shift_items[T, U, E](
    items: Collection[T] | Result[T, E],
    step: Callable[[T], U] | object,
    /,
) -> object:
    if not _takes(step):
        return NotImplemented
    match items:
        case Collection():
            return streamed(items) >> step
        case _:
            return settled(items) >> step
