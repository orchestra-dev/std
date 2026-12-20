from functools import singledispatch
from typing import Final


@singledispatch
def shift_input(_items: object, _step: object, /) -> object:
    return NotImplemented


register_input: Final = shift_input.register(object)
