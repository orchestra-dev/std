from collections.abc import Collection
from functools import singledispatch
from typing import Final


@singledispatch
def shift_collection(_items: object, _step: object, /) -> object:
    return NotImplemented


register_collection: Final = shift_collection.register(Collection)
