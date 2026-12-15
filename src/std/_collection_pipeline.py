from collections.abc import Callable, Collection

from std._collection_entry import register_collection
lazy from std.stream import streamed


def _shift_items[T, U](
    items: Collection[T], step: Callable[[T], U] | object, /
) -> object:
    if not callable(step):
        return NotImplemented
    return streamed(items) >> step


def install_collection_shift() -> None:
    _ = register_collection(_shift_items)
