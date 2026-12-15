from collections.abc import Callable, Collection
from typing import Never, overload

from std.effect import Effect
from std.result import Result
from std.stream import Stream

@overload
def shift_collection[T, U, E = Never, R = Never](
    items: Collection[T], step: Callable[[T], Stream[U, E, R]], /
) -> Stream[U, E, R]: ...
@overload
def shift_collection[T, U, E = Never, R = Never](
    items: Collection[T],
    step: Callable[[T], Stream[U, E, R] | Effect[U, E, R] | Result[U, E] | U],
    /,
) -> Stream[U, E, R]: ...
def register_collection[F: Callable[[Collection[object], object], object]](
    handler: F, /
) -> F: ...
