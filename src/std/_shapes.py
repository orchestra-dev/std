from inspect import signature
from typing import cast
lazy from collections.abc import Callable

from std.result import Ok, catching


def takes_one_input[**P](work: Callable[P, object], /) -> bool:
    match catching(ValueError)(signature)(work):
        case Ok(found):
            return isinstance(catching(TypeError)(found.bind)(None), Ok)
        case _:
            return True


def declared_result[**P](work: Callable[P, object], /) -> object:
    match catching(ValueError, TypeError, NameError)(signature)(work):
        case Ok(found):
            return cast("object", found.return_annotation)
        case _:
            return None
