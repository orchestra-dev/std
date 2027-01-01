from collections.abc import Callable, Collection

from std._pipeline_entry import register_input
from std._steps import TakesSettings
lazy from std.effect import settled
lazy from std.result import Result
lazy from std.stream import streamed


@register_input
def _shift_items[T, U, E](
    items: Collection[T] | Result[T, E], step: Callable[[T], U] | object, /
) -> object:
    if not callable(step) or isinstance(step, TakesSettings):
        return NotImplemented
    if isinstance(items, Collection):
        return streamed(items) >> step
    return settled(items) >> step
