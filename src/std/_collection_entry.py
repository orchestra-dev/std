from collections.abc import Callable, Collection
from typing import Protocol


class CollectionShift(Protocol):
    def __call__[T, U](
        self, source: Collection[T], step: Callable[[T], U], /
    ) -> object: ...


shift_collection: CollectionShift
