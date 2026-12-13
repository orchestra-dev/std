from annotationlib import (
    Format,
    ForwardRef,
    call_evaluate_function,
    get_annotations,
)
from collections.abc import (
    AsyncIterable,
    Awaitable,
    Callable,
    Mapping,
    Sequence,
)
from functools import partial
from inspect import isasyncgenfunction, iscoroutinefunction, unwrap
from itertools import islice
from sys import stdlib_module_names
from types import BuiltinFunctionType, FunctionType, MethodType
from typing import (
    Annotated,
    Final,
    Literal,
    TypeAliasType,
    final,
    get_args,
    get_origin,
)

from std.collections import FrozenOrderedSet, OrderedSet
from std.result import Err, Ok

RECENT_SAMPLES: Final = 3

type SampleKey = tuple[str, str]


@final
class _Undeclared: ...


@final
class Staying:
    __slots__: Sequence[str] = ("steps",)

    def __init__(self) -> None:
        self.steps: frozendict[object, None] = frozendict()


staying: Final = Staying()


def stay(step: object) -> None:
    match step:
        case BuiltinFunctionType() | type():
            staying.steps |= {step: None}
        case FunctionType() if "<locals>" not in step.__qualname__:
            staying.steps |= {step: None}
        case _:
            pass


def may_move(step: object) -> bool:
    match _function(step):
        case FunctionType() | MethodType() as function:
            return _pure(function) and _pure(_through(unwrap, function))
        case _:
            return False


def _through[A](read: Callable[[A], object], given: A, /) -> object:
    return read(given)


def sample_key(step: object) -> SampleKey | None:
    match _function(step):
        case FunctionType() | MethodType() as function:
            return (str(function.__module__), function.__qualname__)
        case _:
            return None


def should_move(samples: Sequence[float], *, crossing: float) -> bool:
    recent = islice(reversed(samples), RECENT_SAMPLES)
    return min(recent, default=crossing) > crossing


def _function(step: object) -> FunctionType | MethodType | None:
    match step:
        case partial():
            return _function(step.func)
        case FunctionType() | MethodType():
            return step
        case _:
            return None


def _pure(function: object) -> bool:
    match function:
        case FunctionType() | MethodType():
            package, _, _ = str(function.__module__).partition(".")
            return not (
                iscoroutinefunction(function)
                or isasyncgenfunction(function)
                or "<lambda>" in function.__qualname__
                or "<locals>" in function.__qualname__
                or package in stdlib_module_names
            ) and _plain(_declared_return(function), seen=FrozenOrderedSet())
        case _:
            return False


def _declared_return(function: FunctionType | MethodType) -> object:
    declared: Mapping[str, object] = get_annotations(
        function, format=Format.FORWARDREF
    )
    return declared.get("return", _Undeclared())


def _plain(annotation: object, *, seen: OrderedSet[TypeAliasType]) -> bool:
    match annotation:
        case _Undeclared() | str() | ForwardRef():
            return False
        case TypeAliasType() if annotation in seen:
            return True
        case TypeAliasType():
            value: object = call_evaluate_function(
                annotation.evaluate_value, Format.FORWARDREF
            )
            return _plain(value, seen=seen | FrozenOrderedSet((annotation,)))
        case type() if issubclass(annotation, Ok | Err):
            return True
        case type():
            return not issubclass(annotation, Awaitable | AsyncIterable)
        case _:
            return _plain_generic(annotation, seen=seen)


def _plain_generic(
    annotation: object, *, seen: OrderedSet[TypeAliasType]
) -> bool:
    origin: object = get_origin(annotation)
    arguments: tuple[object, ...] = get_args(annotation)
    match arguments:
        case _ if origin is Literal:
            return True
        case (declared, *_) if origin is Annotated:
            return _plain(declared, seen=seen)
        case _:
            return (origin is None or _plain(origin, seen=seen)) and all(
                _plain(argument, seen=seen) for argument in arguments
            )
