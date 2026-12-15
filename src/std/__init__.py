from collections.abc import Callable, Collection
from typing import Never, overload

from std import _collection_entry
lazy from std.stream import Stream, StreamStep, streamed


@overload
def shift_collection[T, U, E = Never, R = Never](
    items: Collection[T], step: Callable[[T], Stream[U, E, R]], /
) -> Stream[U, E, R]: ...
@overload
def shift_collection[T, U, E = Never, R = Never](
    items: Collection[T], step: StreamStep[T, U, E, R], /
) -> Stream[U, E, R]: ...
def shift_collection[T, U](
    items: Collection[T], step: Callable[[T], U] | object, /
) -> object:
    if not callable(step):
        return NotImplemented
    return streamed(items) >> step


_collection_entry.shift_collection = shift_collection
