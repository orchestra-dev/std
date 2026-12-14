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
from contextvars import ContextVar
from functools import partial
from inspect import isasyncgenfunction, iscoroutinefunction, unwrap
from sys import getprofile, gettrace, monitoring, stdlib_module_names
from time import thread_time
from types import FunctionType, MethodType
from typing import (
    Annotated,
    Final,
    Literal,
    Protocol,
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
class Sampled:
    __slots__: Sequence[str] = ("key",)

    def __init__(self, *, key: object) -> None:
        self.key: Final = key


@final
class Move:
    __slots__: Sequence[str] = ("key",)

    def __init__(self, *, key: object) -> None:
        self.key: Final = key


type Decision = Stay | Sampled | Move


@final
class _Known:
    __slots__: Sequence[str] = ("movable", "staying")

    def __init__(self) -> None:
        self.staying: frozenset[object] = frozenset()
        self.movable: frozenset[object] = frozenset()


_known: Final = _Known()


class Placing(Protocol):
    @property
    def staying(self) -> frozenset[object]: ...

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> Awaitable[T] | None: ...


placing: Final[ContextVar[Placing | None]] = ContextVar("placing", default=None)
in_worker: Final[ContextVar[bool]] = ContextVar("in_worker", default=False)
counted: Final[ContextVar[bool]] = ContextVar("counted", default=False)


def placed_call[A, T](
    given: A, /, *, step: Callable[[A], T]
) -> Awaitable[T] | None:
    found = placing.get()
    if found is None:
        return None
    key = step_key(step)
    if key in found.staying:
        return None
    return found.placed(given, step=step, key=key)


@final
class _Recent:
    __slots__: Sequence[str] = ("seconds",)

    def __init__(self) -> None:
        self.seconds: FrozenList[float] = FrozenList()


def step_key(step: object) -> object:
    match step:
        case FunctionType() | MethodType():
            name = step.__qualname__
            return name if "<locals>" in name else (step.__module__, name)
        case partial():
            return step_key(step.func)
        case _:
            return type(step)


def observed() -> bool:
    return (
        gettrace() is not None
        or getprofile() is not None
        or any(monitoring.get_tool(tool) for tool in _MONITORING_TOOLS)
    )


@final
class Placement:
    __slots__: Sequence[str] = ("crossing", "samples", "staying")

    def __init__(self) -> None:
        self.crossing: float = FIRST_CROSSING_SECONDS
        self.samples: frozendict[object, _Recent] = frozendict()
        self.staying: frozenset[object] = _known.staying

    def decided(self, step: object, *, key: object) -> Decision:
        if key not in _known.movable:
            if not may_move(step):
                _known.staying |= {key}
                self.staying |= {key}
                return Stay()
            _known.movable |= {key}
        recent = self.recent(key)
        if should_move(recent, crossing=self.crossing):
            return Move(key=key)
        if len(recent) >= RECENT_SAMPLES:
            self.staying |= {key}
            return Stay()
        return Sampled(key=key)

    def moves(self, key: object) -> bool:
        return should_move(self.recent(key), crossing=self.crossing)

    def recent(self, key: object) -> FrozenList[float]:
        match self.samples.get(key):
            case _Recent(seconds=seconds):
                return seconds
            case _:
                return FrozenList()

    def last(self, key: object) -> float:
        *_, found = (self.crossing, *self.recent(key))
        return found

    def sampled(self, key: object, seconds: float) -> None:
        held = self._held(key)
        recent = (*held.seconds, seconds)
        held.seconds = FrozenList(recent[-RECENT_SAMPLES:])

    def _held(self, key: object) -> _Recent:
        match self.samples.get(key):
            case _Recent() as found:
                return found
            case _:
                made = _Recent()
                self.samples |= {key: made}
                return made

    def measured[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> T:
        began = thread_time()
        try:
            return step(given)
        finally:
            self.sampled(key, thread_time() - began)


def may_move(step: object) -> bool:
    match _function(step):
        case FunctionType() | MethodType() as function:
            return all(map(_pure, (function, unwrap(function))))
        case _:
            return False


def should_move(samples: Sequence[float], *, crossing: float) -> bool:
    return min(samples, default=crossing) > crossing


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
