from inspect import (
    isasyncgenfunction,
    iscoroutinefunction,
    signature,
    unwrap,
)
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


def _wrapped[**P](work: Callable[P, object], /) -> object:
    return cast("object", unwrap(work))


def wraps_coroutine[**P](work: Callable[P, object], /) -> bool:
    return not iscoroutinefunction(work) and iscoroutinefunction(_wrapped(work))


def wraps_async_generator[**P](work: Callable[P, object], /) -> bool:
    return not isasyncgenfunction(work) and isasyncgenfunction(_wrapped(work))
