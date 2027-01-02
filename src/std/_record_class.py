from annotationlib import Format, call_annotate_function
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import MISSING, FrozenInstanceError, dataclass
from functools import partial
from itertools import chain
from threading import RLock
from time import thread_time
from types import CellType, FunctionType
from typing import (
    Final,
    Never,
    Protocol,
    cast,
    final,
    override,
    runtime_checkable,
)

HASH: Final = "std_record_hash"
_FIELDS_HASH: Final = "std_record_fields_hash"
_NAMES: Final = "std_record_names"
KINDS: Final = "std_record_kinds"
_CLASS_SCOPE: Final = "__classdict__"
_GENERATED: Final = (
    "__init__",
    "__repr__",
    "__match_args__",
    "__dataclass_fields__",
    "__dataclass_params__",
)
_COMPARED: Final = ("__eq__", _FIELDS_HASH)
_FROZEN: Final = (
    "__setattr__",
    "__delattr__",
    "__getstate__",
    "__setstate__",
    "__init_subclass__",
)
_DROPPED: Final = frozenset(("__dict__", "__weakref__"))
_COMPLETING: Final = RLock()
_SPENT: Final = ContextVar("std_record_completing_seconds", default=0.0)
_STORE: Final = object.__setattr__


def completing_seconds() -> float:
    return _SPENT.get()


class _Planned(Protocol):
    std_record_hash: int
    std_record_names: Sequence[str]

    def std_record_fields_hash(self) -> int: ...


@final
class _Plan:
    __slots__: Sequence[str] = ("built", "complete", "eq", "pending", "source")

    def __init__(self, source: type, /, *, eq: bool) -> None:
        self.source: Final = source
        self.eq: Final = eq
        self.built: type = source
        self.pending: Sequence[str] = ()
        self.complete: bool = False


@final
@dataclass(frozen=True, slots=True)
class _Pending:
    plan: _Plan
    name: str

    def __get__(self, instance: object, owner: type | None = None) -> object:
        _complete(self.plan)
        return cast(
            "object",
            getattr(instance if instance is not None else owner, self.name),
        )


def _complete(plan: _Plan, /) -> None:
    began = thread_time()
    with _COMPLETING:
        if not plan.complete:
            _fill(plan)
    _ = _SPENT.set(_SPENT.get() + thread_time() - began)


def _fill(plan: _Plan, /) -> None:
    engine = cast(
        "type", dataclass(frozen=True, kw_only=True, eq=plan.eq)(plan.source)
    )
    made = cast("Mapping[str, object]", vars(engine))
    described = _described(made)
    if not all(name in described for name in _base_names(plan.built)):
        message = f"{engine.__qualname__} declares a field std cannot plan"
        raise TypeError(message)
    for name in plan.pending:
        source = "__hash__" if name == _FIELDS_HASH else name
        if source in made:
            setattr(plan.built, name, made.get(source))
        else:
            delattr(plan.built, name)
    plan.complete = True


def _described(made: Mapping[str, object], /) -> Mapping[str, object]:
    found = made.get("__dataclass_fields__")
    return cast("Mapping[str, object]", found) if found is not None else {}


@final
class _Frozen:
    __slots__: Sequence[str] = ()

    @override
    def __setattr__(self, name: str, value: object, /) -> Never:
        message = f"cannot assign to field {name!r}"
        raise FrozenInstanceError(message)

    @override
    def __delattr__(self, name: str, /) -> Never:
        message = f"cannot delete field {name!r}"
        raise FrozenInstanceError(message)

    @override
    def __getstate__(self: _Planned) -> frozendict[str, object]:
        return frozendict[str, object]() | {
            name: cast("object", getattr(self, name))
            for name in self.std_record_names
        }

    def __setstate__(self, state: Mapping[str, object], /) -> None:
        for name, value in state.items():
            _STORE(self, name, value)

    @override
    def __hash__(self: _Planned) -> int:
        try:
            return self.std_record_hash
        except AttributeError:
            found = self.std_record_fields_hash()
            _STORE(self, HASH, found)
            return found

    @override
    def __init_subclass__(cls) -> Never:
        message = f"{cls.__qualname__} extends a record: hold the record in a field instead"
        raise TypeError(message)


@final
class _Form:
    __slots__: Sequence[str] = ()

    def __getitem__(self, _key: object, /) -> _Form:
        return self

    def __or__(self, _other: object, /) -> _Form:
        return self

    def __ror__(self, _other: object, /) -> _Form:
        return self

    def __call__(self, *_args: object, **_named: object) -> _Form:
        return self

    def __iter__(self) -> Iterator[_Form]:
        return iter((self,))

    def __getattr__(self, name: str, /) -> _Form:
        return _MARKED.get(name, _FIELD)


_FIELD: Final = _Form()
_CLASS_VARIABLE: Final = _Form()
_UNSUPPORTED: Final = _Form()
_MARKED: Final[Mapping[str, _Form]] = {
    "ClassVar": _CLASS_VARIABLE,
    "InitVar": _UNSUPPORTED,
    "KW_ONLY": _UNSUPPORTED,
}


@final
class _Scope:
    __slots__: Sequence[str] = ()

    def __getitem__(self, name: str, /) -> _Form:
        return _MARKED.get(name, _FIELD)


_SCOPE: Final = _Scope()


def _forms(cls: type, /) -> Mapping[str, object]:
    body = cast("Mapping[str, object]", vars(cls))
    match body.get("__annotate_func__"):
        case FunctionType() as annotate:
            closure = tuple(
                CellType(_SCOPE if name == _CLASS_SCOPE else _FIELD)
                for name in annotate.__code__.co_freevars
            )
            return cast(
                "Mapping[str, object]",
                FunctionType(annotate.__code__, {}, closure=closure)(
                    Format.VALUE_WITH_FAKE_GLOBALS
                ),
            )
        case _:
            written = body.get("__annotations__")
            return (
                cast("Mapping[str, object]", written)
                if written is not None
                else {}
            )


def _is_field(form: object, /, *, owner: str) -> bool:
    match form:
        case str():
            unsupported = "KW_ONLY" in form
            class_variable = "ClassVar" in form
        case _:
            unsupported = form is _UNSUPPORTED
            class_variable = form is _CLASS_VARIABLE
    if unsupported:
        message = f"{owner} is not a field a record can hold"
        raise TypeError(message)
    return not class_variable


def _own_names(cls: type, /) -> Sequence[str]:
    body = cast("Mapping[str, object]", vars(cls))
    if "__slots__" in body:
        message = f"{cls.__qualname__} already declares __slots__"
        raise TypeError(message)
    names = tuple(
        name
        for name, form in _forms(cls).items()
        if _is_field(form, owner=f"{cls.__qualname__}.{name}")
    )
    for name in names:
        if type(body.get(name)).__hash__ is None:
            kind = type(body.get(name)).__name__
            message = f"mutable default {kind} for field {name} is not allowed: use default_factory"
            raise ValueError(message)
    return names


def _base_names(base: type, /) -> Sequence[str]:
    body = cast("Mapping[str, object]", vars(base))
    planned = body.get(_NAMES)
    if planned is not None:
        return cast("Sequence[str]", planned)
    return tuple(_described(body))


def _inherited_names(cls: type, /) -> Sequence[str]:
    return tuple(
        dict.fromkeys(
            name
            for base in reversed(cls.__mro__[1:])
            for name in _base_names(base)
        )
    )


def _functions(member: object, /) -> Iterator[FunctionType]:
    match member:
        case classmethod() | staticmethod():
            yield from _functions(cast("object", member.__func__))
        case property():
            for part in (member.fget, member.fset, member.fdel):
                yield from _functions(part)
        case FunctionType():
            yield member
        case _:
            return


def _holds(cell: CellType, source: type, /) -> bool:
    try:
        held = cast("object", cell.cell_contents)
    except ValueError:
        return False
    return held is source


def _rebind(source: type, built: type, /) -> None:
    body = cast("Mapping[str, object]", vars(source))
    found = map(_functions, body.values())
    functions = chain.from_iterable(found)
    cells = (
        cell for function in functions for cell in function.__closure__ or ()
    )
    for cell in cells:
        if _holds(cell, source):
            cell.cell_contents = built


@runtime_checkable
class Kind(Protocol):
    def field_default(self) -> object: ...
    def declared_as(self, declared: object, /) -> object: ...


def _declared(
    wanted: Format,
    /,
    *,
    original: FunctionType,
    kinds: Mapping[str, Kind],
    owner: type,
) -> Mapping[str, object]:
    if wanted is Format.VALUE_WITH_FAKE_GLOBALS:
        raise NotImplementedError
    found = cast(
        "Mapping[str, object]",
        call_annotate_function(original, wanted, owner=owner),
    )
    if wanted is Format.STRING:
        return found
    plain = {name: form for name, form in found.items() if name not in kinds}
    kinded = {
        name: kind.declared_as(found.get(name))
        for name, kind in kinds.items()
        if name in found
    }
    return {name: kinded.get(name, plain.get(name)) for name in found}


def _own_kinds(source: type, own: Sequence[str], /) -> Mapping[str, Kind]:
    body = cast("Mapping[str, object]", vars(source))
    kinds = {
        name: found
        for name in own
        if isinstance(found := body.get(name), Kind)
        and not isinstance(found, type)
    }
    for name, kind in kinds.items():
        default = kind.field_default()
        if default is MISSING:
            delattr(source, name)
        else:
            setattr(source, name, default)
    return kinds


def _with_kinds(
    source: type,
    built: type,
    /,
    *,
    kinds: Mapping[str, Kind],
) -> None:
    members = cast("Mapping[str, object]", vars(source))
    match members.get("__annotate_func__"):
        case FunctionType() as original if kinds:
            declared = cast(
                "Callable[[int], dict[str, object]]",
                partial(_declared, original=original, kinds=kinds, owner=built),
            )
            source.__annotate__ = declared
            built.__annotate__ = declared
        case _:
            pass


def record_class[T](cls: type[T], /, *, eq: bool) -> type[T]:
    body = cast("Mapping[str, object]", vars(cls))
    own = _own_names(cls)
    kinds = _own_kinds(cls, own)
    inherited = _inherited_names(cls)
    plan = _Plan(cls, eq=eq)
    frozen = cast("Mapping[str, object]", vars(_Frozen))
    wanted = (*_GENERATED, *(_COMPARED if eq else ()))
    described = () if cls.__doc__ else ("__doc__",)
    plan.pending = tuple(
        name for name in (*wanted, *described) if body.get(name) is None
    )
    namespace = {
        **{name: _Pending(plan, name) for name in plan.pending},
        **{name: hook for name, hook in frozen.items() if name in _FROZEN},
        **{
            name: member
            for name, member in body.items()
            if name not in {*_DROPPED, *own, *plan.pending}
        },
        **({"__hash__": frozen.get("__hash__")} if eq else {}),
        "__slots__": (
            *(name for name in own if name not in inherited),
            *((HASH,) if eq else ()),
        ),
        _NAMES: tuple(dict.fromkeys((*inherited, *own))),
        KINDS: frozendict[str, Kind]() | {**kinds},
    }
    built = cast("type[T]", type(cls)(cls.__name__, cls.__bases__, namespace))
    plan.built = built
    _with_kinds(cls, built, kinds=kinds)
    _rebind(cls, built)
    return built


def fill_record(new: object, values: Mapping[str, object], /) -> None:
    kind = type(new)
    held = cast("object", getattr(kind, _NAMES, ()))
    names = cast("Sequence[str]", held)
    if set(values) != set(names):
        message = f"{type(new).__qualname__} takes exactly its fields: {', '.join(names)}"
        raise TypeError(message)
    for name, value in values.items():
        _STORE(new, name, value)
