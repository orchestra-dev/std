from collections.abc import Callable, Collection
from typing import Never, overload

from std.effect import Effect
from std.result import Result
from std.stream import Pure, PureStep, Stream

@overload
def shift_input[T, E, U, F = Never](
    items: Result[T, E],
    step: PureStep[T, ..., U, F, object] | Pure[T, U, F],
    /,
) -> Result[U, E | F]: ...
@overload
def shift_input[T, U, F = Never](
    items: Collection[T],
    step: PureStep[T, ..., U, F, object] | Pure[T, U, F],
    /,
) -> Stream[U, F]: ...
@overload
def shift_input[T, U, E = Never, R = Never](
    items: Collection[T], step: Callable[[T], Stream[U, E, R]], /
) -> Stream[U, E, R]: ...
@overload
def shift_input[T, U, E = Never, R = Never](
    items: Collection[T],
    step: Callable[[T], Stream[U, E, R] | Effect[U, E, R] | Result[U, E] | U],
    /,
) -> Stream[U, E, R]: ...
@overload
def shift_input[T, E, U, F = Never, S = Never](
    items: Result[T, E],
    step: Callable[[T], Effect[U, F, S] | Result[U, F]],
    /,
) -> Effect[U, E | F, S]: ...
@overload
def shift_input[T, E, U, F = Never, S = Never](
    items: Result[T, E],
    step: Callable[[T], Effect[U, F, S] | Result[U, F] | U],
    /,
) -> Effect[U, E | F, S]: ...
def register_input[
    F: Callable[[Collection[object] | Result[object, object], object], object]
](handler: F, /) -> F: ...
