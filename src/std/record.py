import dataclasses
from annotationlib import Format, get_annotations
from collections.abc import Callable, Hashable, Sequence
from copyreg import pickle
from dataclasses import dataclass, is_dataclass
from functools import partial, update_wrapper
from operator import methodcaller
from threading import RLock, local
from time import thread_time
from types import CellType, FunctionType, GenericAlias, new_class
from typing import (
    Final,
    Generic,
    Literal,
    Never,
    Protocol,
    cast,
    dataclass_transform,
    final,
    overload,
    override,
)

from std._error_parts import by_parts
from std._pydantic import configured

field: Final = dataclasses.field
fields: Final = dataclasses.fields
replace: Final = dataclasses.replace
asdict: Final = dataclasses.asdict
is_record: Final = is_dataclass
MISSING: Final = dataclasses.MISSING
type Field[T] = dataclasses.Field[T]

_HASH: Final = "std_record_hash"
_FIELDS_HASH: Final = "std_record_fields_hash"
_PLAN: Final = "std_record_plan"
_MARKERS: Final = ("ClassVar", "InitVar", "KW_ONLY")
_DROPPED: Final = frozenset(("__dict__", "__weakref__"))
_GENERATED: Final = ("__init__", "__repr__", "__match_args__")
_DESCRIBED: Final = ("__dataclass_fields__", "__dataclass_params__")
_COMPLETING: Final = RLock()


@final
class _Spent(local):
    seconds: float = 0.0


_SPENT: Final = _Spent()


def completing_seconds() -> float:
    return _SPENT.seconds


class _KeepsHash(Protocol):
    std_record_hash: int

    def std_record_fields_hash(self) -> int: ...


@final
class _Plan:
    __slots__: Sequence[str] = ("built", "complete", "eq", "names", "source")

    def __init__(
        self, source: type, /, *, names: Sequence[str], eq: bool
    ) -> None:
        self.source: type = source
        self.built: type = source
        self.names: Sequence[str] = names
        self.eq: bool = eq
        self.complete: bool = False


@final
class _Pending:
    __slots__: Sequence[str] = ("name", "plan")

    def __init__(self, plan: _Plan, name: str, /) -> None:
        self.plan: _Plan = plan
        self.name: str = name

    def __get__(self, instance: object, owner: type | None = None) -> object:
        _complete(self.plan)
        return getattr(owner if instance is None else instance, self.name)


def _complete(plan: _Plan, /) -> None:
    began = thread_time()
    try:
        _completed(plan)
    finally:
        _SPENT.seconds += thread_time() - began


def _completed(plan: _Plan, /) -> None:
    with _COMPLETING:
        if plan.complete:
            return
        engine = dataclass(frozen=True, kw_only=True, eq=plan.eq)(plan.source)
        found = tuple(item.name for item in dataclasses.fields(engine))
        inherited = len(found) - len(plan.names)
        if found[inherited:] != tuple(plan.names):
            message = f"{engine.__qualname__} declares fields std cannot plan"
            raise TypeError(message)
        made = vars(engine)
        for name, member in tuple(vars(plan.built).items()):
            if isinstance(member, _Pending) and member.plan is plan:
                source = "__hash__" if name == _FIELDS_HASH else name
                if source in made:
                    setattr(plan.built, name, made[source])
                else:
                    delattr(plan.built, name)
        plan.complete = True


def _kept_hash(self: _KeepsHash) -> int:
    try:
        return self.std_record_hash
    except AttributeError:
        found = self.std_record_fields_hash()
        object.__setattr__(self, _HASH, found)
        return found


def _refuse_set(self: object, name: str, _value: object) -> Never:
    message = f"cannot assign to field {name!r}"
    raise dataclasses.FrozenInstanceError(message)


def _refuse_delete(self: object, name: str) -> Never:
    message = f"cannot delete field {name!r}"
    raise dataclasses.FrozenInstanceError(message)


def _state(self: object) -> list[object]:
    return [getattr(self, item.name) for item in dataclasses.fields(self)]


def _restore(self: object, state: Sequence[object]) -> None:
    for item, value in zip(dataclasses.fields(self), state, strict=False):
        object.__setattr__(self, item.name, value)


def _rebound(member: object, /, *, source: type, built: type) -> None:
    match member:
        case classmethod() | staticmethod():
            _rebound(member.__func__, source=source, built=built)
        case property():
            for part in (member.fget, member.fset, member.fdel):
                _rebound(part, source=source, built=built)
        case FunctionType() if "__class__" in member.__code__.co_freevars:
            for cell in member.__closure__ or ():
                try:
                    if cell.cell_contents is source:
                        cell.cell_contents = built
                except ValueError:
                    continue
        case _:
            pass


def _inherited(cls: type, /) -> Sequence[str] | None:
    names: list[str] = []
    for base in reversed(cls.__mro__[1:]):
        plan = vars(base).get(_PLAN)
        if isinstance(plan, _Plan):
            names.extend(name for name in plan.names if name not in names)
        elif "__dataclass_fields__" in vars(base) or "__slots__" not in vars(
            base
        ):
            if base is not object and base is not Generic:
                return None
    return names


class _Marked(Exception):
    pass


@final
class _Form:
    __slots__: Sequence[str] = ()

    def __getitem__(self, _key: object) -> _Form:
        return self

    def __or__(self, _other: object) -> _Form:
        return self

    __ror__ = __or__

    def __call__(self, *_args: object, **_named: object) -> _Form:
        return self

    def __getattr__(self, name: str) -> _Form:
        if name in _MARKERS:
            raise _Marked
        return self


_FORM: Final = _Form()
_CLASS_SCOPE: Final = ("__classdict__",)


@final
class _Forms(dict[str, object]):
    __slots__: Sequence[str] = ()

    def __missing__(self, key: str) -> object:
        if key in _MARKERS:
            raise _Marked
        return _FORM


def _declared(cls: type, /) -> Sequence[str] | None:
    annotate = vars(cls).get("__annotate_func__")
    if annotate is None:
        return ()
    if (
        not isinstance(annotate, FunctionType)
        or annotate.__code__.co_freevars != _CLASS_SCOPE
    ):
        found = get_annotations(cls, format=Format.STRING)
        marked = any(
            marker in form for form in found.values() for marker in _MARKERS
        )
        return None if marked else tuple(found)
    try:
        named = FunctionType(
            annotate.__code__, {}, closure=(CellType(_Forms()),)
        )(Format.VALUE_WITH_FAKE_GLOBALS)
    except _Marked:
        return None
    return tuple(named)


def _planned(cls: type, /, *, eq: bool) -> type | None:
    body = vars(cls)
    if "__slots__" in body:
        return None
    inherited = _inherited(cls)
    if inherited is None:
        return None
    names = _declared(cls)
    if names is None:
        return None
    for name in names:
        default = body.get(name)
        if type(default).__hash__ is None:
            message = f"mutable default {type(default)} for field {name} is not allowed: use default_factory"
            raise ValueError(message)
    plan = _Plan(cls, names=names, eq=eq)
    hashed = eq and _HASH not in (
        slot
        for base in cls.__mro__[1:]
        for slot in vars(base).get("__slots__", ())
    )
    pending = (
        *_GENERATED,
        *_DESCRIBED,
        *(("__eq__", _FIELDS_HASH) if eq else ()),
    )
    namespace = {
        **{name: _Pending(plan, name) for name in pending if name not in body},
        **{
            name: member
            for name, member in body.items()
            if name not in _DROPPED and name not in names
        },
        "__slots__": (
            *(name for name in names if name not in inherited),
            *((_HASH,) if hashed else ()),
        ),
        "__setattr__": _refuse_set,
        "__delattr__": _refuse_delete,
        "__getstate__": body.get("__getstate__", _state),
        "__setstate__": body.get("__setstate__", _restore),
        _PLAN: plan,
    }
    if eq:
        namespace["__hash__"] = _kept_hash
    if body.get("__doc__") is None:
        namespace["__doc__"] = _Pending(plan, "__doc__")
    built = type(cls)(cls.__name__, cls.__bases__, namespace)
    plan.built = built
    for member in body.values():
        _rebound(member, source=cls, built=built)
    return built


class _HashedOnce:
    __slots__: Sequence[str] = ()

    @override
    def __hash__(self: _KeepsHash) -> int:
        try:
            return self.std_record_hash
        except AttributeError:
            found = super().__hash__()
            object.__setattr__(self, _HASH, found)
            return found


def _keeping_hash[T](built: type[T], /) -> type[T]:
    parameters: tuple[object, ...] = getattr(built, "__parameters__", ())
    kept = new_class(
        "record",
        (
            _HashedOnce,
            GenericAlias(built, parameters) if parameters else built,
        ),
        exec_body=methodcaller("update", {"__slots__": (_HASH,)}),
    )
    return cast("type[T]", update_wrapper(kept, built, updated=()))


def _recorded[T](
    cls: type[T], /, *, unknown: Literal["forbid", "ignore"]
) -> type[T]:
    planned = _planned(cls, eq=True)
    if planned is not None:
        return configured(cast("type[T]", planned), config={"extra": unknown})
    built = dataclass(frozen=True, slots=True, kw_only=True)(cls)
    hashed = issubclass(built, Hashable) and not issubclass(built, _HashedOnce)
    return configured(
        _keeping_hash(built) if hashed else built, config={"extra": unknown}
    )


@overload
def record[T](cls: type[T]) -> type[T]: ...


@overload
def record[T](
    *, unknown: Literal["forbid", "ignore"] = "forbid"
) -> Callable[[type[T]], type[T]]: ...


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(field,)
)
def record[T](
    cls: type[T] | None = None,
    *,
    unknown: Literal["forbid", "ignore"] = "forbid",
) -> type[T] | Callable[[type[T]], type[T]]:
    if cls is None:
        return partial(_recorded, unknown=unknown)
    return _recorded(cls, unknown=unknown)


@dataclass_transform(
    frozen_default=True,
    kw_only_default=True,
    eq_default=False,
    field_specifiers=(field,),
)
def stateful[T](cls: type[T]) -> type[T]:
    planned = _planned(cls, eq=False)
    if planned is not None:
        return cast("type[T]", planned)
    return dataclass(frozen=True, slots=True, kw_only=True, eq=False)(cls)


@dataclass_transform(kw_only_default=True, field_specifiers=(field,))
def error[T: Exception](cls: type[T]) -> type[T]:
    built = dataclass(kw_only=True)(cls)
    pickle(built, by_parts)
    return built
