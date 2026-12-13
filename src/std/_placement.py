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
from sys import getprofile, gettrace, monitoring, stdlib_module_names
from time import thread_time
from types import FunctionType, MethodType
from typing import (
    Annotated,
    Final,
    Literal,
    TypeAliasType,
    final,
    get_args,
    get_origin,
)

from std.collections import FrozenList, FrozenOrderedSet, OrderedSet
from std.result import Err, Ok

FIRST_CROSSING_SECONDS: Final = 0.0002
RECENT_SAMPLES: Final = 3
_MONITORING_TOOLS: Final = range(6)


@final
class _Undeclared: ...


@final
class Stay: ...


@final
class InPlace:
    __slots__: Sequence[str] = ("key",)

    def __init__(self, *, key: object) -> None:
        self.key: Final = key


@final
class Move:
    __slots__: Sequence[str] = ("key",)

    def __init__(self, *, key: object) -> None:
        self.key: Final = key


type Decision = Stay | InPlace | Move


@final
class _Known:
    __slots__: Sequence[str] = ("fast", "movable")

    def __init__(self) -> None:
        self.fast: frozenset[object] = frozenset()
        self.movable: frozenset[object] = frozenset()


_known: Final = _Known()


def step_key(step: object) -> object:
    match step:
        case FunctionType():
            name = step.__qualname__
            return name if "<locals>" in name else step
        case partial():
            return step_key(step.func)
        case MethodType():
            return (step.__module__, step.__qualname__)
        case _:
            return type(step)


def fast(step: object) -> bool:
    known = _known.fast
    match step:
        case FunctionType():
            return step in known or step.__qualname__ in known
        case partial():
            return fast(step.func)
        case _:
            return step_key(step) in known


def observed() -> bool:
    return (
        gettrace() is not None
        or getprofile() is not None
        or any(monitoring.get_tool(tool) for tool in _MONITORING_TOOLS)
    )


@final
class Placement:
    __slots__: Sequence[str] = ("crossing", "samples")

    def __init__(self) -> None:
        self.crossing: float = FIRST_CROSSING_SECONDS
        self.samples: frozendict[object, FrozenList[float]] = frozendict()

    def decided(self, step: object) -> Decision:
        key = step_key(step)
        if key in _known.fast or observed():
            return Stay()
        if key not in _known.movable:
            if not may_move(step):
                _known.fast |= {key}
                return Stay()
            _known.movable |= {key}
        recent = self.samples.get(key, FrozenList())
        if should_move(recent, crossing=self.crossing):
            return Move(key=key)
        if len(recent) >= RECENT_SAMPLES:
            _known.fast |= {key}
            return Stay()
        return InPlace(key=key)

    def moves(self, key: object) -> bool:
        return not observed() and should_move(
            self.samples.get(key, FrozenList()), crossing=self.crossing
        )

    def sampled(self, key: object, seconds: float) -> None:
        recent = (*self.samples.get(key, FrozenList()), seconds)
        self.samples |= {key: FrozenList(recent[-RECENT_SAMPLES:])}

    def measured[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> T:
        began = thread_time()
        try:
            return step(given)
        finally:
            self.sampled(key, thread_time() - began)


def may_move(
    step: object,
    *,
    unwrapping: Callable[[FunctionType | MethodType], object] = unwrap,
) -> bool:
    match _function(step):
        case FunctionType() | MethodType() as function:
            return _pure(function) and _pure(unwrapping(function))
        case _:
            return False


def should_move(samples: Sequence[float], *, crossing: float) -> bool:
    recent = samples[-RECENT_SAMPLES:]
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
