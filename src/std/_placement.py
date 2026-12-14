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
from enum import Enum, auto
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
from std.result import Err, Ok, catching

CROSSING_SECONDS: Final = 0.0002
RECENT_SAMPLES: Final = 3
_MONITORING_TOOLS: Final = range(6)


class Decision(Enum):
    STAY = auto()
    SAMPLE = auto()
    MOVE = auto()


@final
class KnownSteps:
    __slots__: Sequence[str] = ("movable", "staying")

    def __init__(self) -> None:
        self.staying: frozenset[object] = frozenset()
        self.movable: frozenset[object] = frozenset()


class Placing(Protocol):
    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> Awaitable[T] | None: ...


placing: Final[ContextVar[Placing | None]] = ContextVar("placing", default=None)
in_worker: Final[ContextVar[bool]] = ContextVar("in_worker", default=False)


def placed_call[A, T](
    given: A, /, *, step: Callable[[A], T]
) -> Awaitable[T] | None:
    found = placing.get()
    return (
        found.placed(given, step=step, key=step_key(step))
        if found is not None
        else None
    )


@final
class _Recent:
    __slots__: Sequence[str] = ("seconds",)

    def __init__(self) -> None:
        self.seconds: FrozenList[float] = FrozenList()


def unwrap_partial(step: object) -> object:
    return unwrap_partial(step.func) if isinstance(step, partial) else step


def step_key(step: object) -> object:
    match unwrap_partial(step):
        case FunctionType() | MethodType() as function:
            name = function.__qualname__
            return name if "<locals>" in name else (function.__module__, name)
        case other:
            return type(other)


def observed() -> bool:
    return (
        gettrace() is not None
        or getprofile() is not None
        or any(monitoring.get_tool(tool) for tool in _MONITORING_TOOLS)
    )


@final
class Placement:
    __slots__: Sequence[str] = ("_known", "_staying", "samples")

    def __init__(self, *, known: KnownSteps) -> None:
        self._known: Final = known
        self._staying: frozenset[object] = known.staying
        self.samples: frozendict[object, _Recent] = frozendict()

    def decided(self, step: object, *, key: object) -> Decision:
        if key in self._staying or not self._eligible(step, key=key):
            return Decision.STAY
        recent = self.recent(key)
        if min(recent, default=CROSSING_SECONDS) > CROSSING_SECONDS:
            return Decision.MOVE
        if len(recent) >= RECENT_SAMPLES:
            self._staying |= {key}
            return Decision.STAY
        return Decision.SAMPLE

    def _eligible(self, step: object, *, key: object) -> bool:
        known = key in self._known.movable
        movable = known or may_move(step)
        if not known:
            if movable:
                self._known.movable |= {key}
            else:
                self._known.staying |= {key}
                self._staying |= {key}
        return movable

    def recent(self, key: object) -> FrozenList[float]:
        match self.samples.get(key):
            case _Recent(seconds=seconds):
                return seconds
            case _:
                return FrozenList()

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
    match unwrap_partial(step):
        case FunctionType() | MethodType() as function:
            return all(map(_pure, (function, unwrap(function))))
        case _:
            return False


def _pure(function: object) -> bool:
    match function:
        case FunctionType() | MethodType():
            package, _, _ = str(function.__module__).partition(".")
            return not (
                iscoroutinefunction(function)
                or isasyncgenfunction(function)
                or "<locals>" in function.__qualname__
                or package in stdlib_module_names
            ) and _returns_plain(function)
        case _:
            return False


def _returns_plain(function: FunctionType | MethodType) -> bool:
    match catching(Exception)(partial(_plain_return, function))():
        case Ok(True):
            return True
        case _:
            return False


def _plain_return(function: FunctionType | MethodType) -> bool:
    declared: Mapping[str, object] = get_annotations(
        function, format=Format.STRING
    )
    match declared.get("return"):
        case str() as spelled:
            return _plain(spelled, seen=FrozenOrderedSet(), owner=function)
        case _:
            return False


def _plain(
    annotation: object,
    *,
    seen: OrderedSet[TypeAliasType],
    owner: FunctionType | MethodType,
) -> bool:
    match annotation:
        case str():
            module = str(owner.__module__)
            spelled = ForwardRef(annotation, module=module, owner=owner)
            return _plain(spelled, seen=seen, owner=owner)
        case ForwardRef():
            return _plain_resolved(
                annotation.evaluate(owner=owner, format=Format.FORWARDREF),
                seen=seen,
                owner=owner,
            )
        case TypeAliasType():
            return annotation in seen or _plain_alias(
                annotation, seen=seen, owner=owner
            )
        case type() if issubclass(annotation, Ok | Err):
            return True
        case type():
            return not issubclass(annotation, Awaitable | AsyncIterable)
        case _:
            return _plain_generic(annotation, seen=seen, owner=owner)


def _plain_alias(
    alias: TypeAliasType,
    *,
    seen: OrderedSet[TypeAliasType],
    owner: FunctionType | MethodType,
) -> bool:
    value: object = call_evaluate_function(
        alias.evaluate_value, Format.FORWARDREF
    )
    aliased = seen | FrozenOrderedSet((alias,))
    return _plain(value, seen=aliased, owner=owner)


def _plain_resolved(
    resolved: object,
    *,
    seen: OrderedSet[TypeAliasType],
    owner: FunctionType | MethodType,
) -> bool:
    match resolved:
        case ForwardRef():
            return False
        case _:
            return _plain(resolved, seen=seen, owner=owner)


def _plain_generic(
    annotation: object,
    *,
    seen: OrderedSet[TypeAliasType],
    owner: FunctionType | MethodType,
) -> bool:
    origin: object = get_origin(annotation)
    arguments: tuple[object, ...] = get_args(annotation)
    match arguments:
        case _ if origin is Literal:
            return True
        case (declared, *_) if origin is Annotated:
            return _plain(declared, seen=seen, owner=owner)
        case _:
            return (
                origin is None or _plain(origin, seen=seen, owner=owner)
            ) and all(
                _plain(argument, seen=seen, owner=owner)
                for argument in arguments
            )
