from inspect import signature
lazy from collections.abc import Callable

from std.result import Ok, catching


def takes_one_input[**P](work: Callable[P, object], /) -> bool:
    match catching(ValueError)(signature)(work):
        case Ok(found):
            return isinstance(catching(TypeError)(found.bind)(None), Ok)
        case _:
            return True
