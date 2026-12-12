from functools import wraps
from itertools import chain
from typing import (
    Final,
    Never,
    Protocol,
    Self,
    TypeIs,
    final,
    overload,
    override,
)
lazy from collections.abc import Callable, Iterable, Iterator, Sequence

lazy from _typeshed import DataclassInstance

from std.collections import FrozenList
from std.record import record


@final
class Ok[T]:
    __slots__: Sequence[str] = ("_value",)
    __match_args__: Final = ("value",)

    def __init__(self, value: T, /) -> None:
        self._value: Final[T] = value

    @property
    def value(self) -> T:
        return self._value

    @override
    def __eq__(self, other: object) -> bool:
        return isinstance(other, Ok) and _value(self) == _value(other)

    @override
    def __hash__(self) -> int:
        return hash((Ok, self._value))

    @override
    def __repr__(self) -> str:
        return f"Ok({self._value!r})"

    def __rshift__[U, F = Never](
        self, step: Callable[[T], Ok[U] | Err[F] | U]
    ) -> Ok[U] | Err[F]:
        return outcome(step(self._value))

    def __or__(self, _: Callable[[Never], object]) -> Ok[T]:
        return self

    @overload
    def __and__[U](self, other: Ok[U]) -> Ok[tuple[T, U]]: ...

    @overload
    def __and__[F](self, other: Err[F]) -> Err[F]: ...

    def __and__[U, F](self, other: Ok[U] | Err[F]) -> Ok[tuple[T, U]] | Err[F]:
        match other:
            case Ok(value):
                return Ok((self._value, value))
            case failure:
                return failure

    def on(self, _: type[object]) -> Self:
        return self

    def merged(self) -> Ok[T]:
        return self

    def failing_as(self, _: Callable[[Never], object]) -> Ok[T]:
        return self

    def on_success[F = Never](
        self, step: Callable[[T], Ok[object] | Err[F] | object]
    ) -> Ok[T] | Err[F]:
        return _unless_failed(outcome(step(self._value)), kept=self)

    def on_failure(self, _: Callable[[Never], object]) -> Ok[T]:
        return self


def _value(found: Ok[object]) -> object:
    return found.value


@final
class Err[E]:
    __slots__: Sequence[str] = ("_error",)
    __match_args__: Final = ("error",)

    def __init__(self, error: E, /) -> None:
        self._error: Final[E] = error

    @property
    def error(self) -> E:
        return self._error

    @override
    def __eq__(self, other: object) -> bool:
        return isinstance(other, Err) and _error(self) == _error(other)

    @override
    def __hash__(self) -> int:
        return hash((Err, self._error))

    @override
    def __repr__(self) -> str:
        return f"Err({self._error!r})"

    def __rshift__(self, _: Callable[[Never], object]) -> Err[E]:
        return self

    def __or__[U, F = Never](
        self, handle: Callable[[E], Ok[U] | Err[F] | U]
    ) -> Ok[U] | Err[F]:
        return outcome(handle(self._error))

    def __and__(self, _: Ok[object] | Err[object]) -> Err[E]:
        return self

    def on[X](self, kind: type[X]) -> _OnErr[E, X]:
        return _OnErr(self, kind=kind)

    def merged(self) -> Ok[E]:
        return Ok(self._error)

    def failing_as[F](self, convert: Callable[[E], F]) -> Err[F]:
        return Err(convert(self._error))

    def on_success(self, _: Callable[[Never], object]) -> Err[E]:
        return self

    def on_failure[F = Never](
        self, step: Callable[[E], Ok[object] | Err[F] | object]
    ) -> Err[E | F]:
        return _unless_failed(outcome(step(self._error)), kept=self)


def _caught[X, Rest](
    failure: Err[X | Rest], *, kind: type[X]
) -> TypeIs[Err[X]]:
    return isinstance(failure.error, kind)


def _uncaught[X, Rest](
    failure: Err[X | Rest], *, kind: type[X]
) -> TypeIs[Err[Rest]]:
    return not isinstance(failure.error, kind)


def _split[X, Rest](
    failure: Err[X | Rest], *, kind: type[X]
) -> Ok[X] | Err[Rest]:
    failures = (failure,)
    return next(
        chain(
            (
                Ok(found.error)
                for found in failures
                if _caught(found, kind=kind)
            ),
            (found for found in failures if _uncaught(found, kind=kind)),
        )
    )


@final
class _OnErr[E, X]:
    __slots__: Sequence[str] = ("_failure", "_kind")

    def __init__(self, failure: Err[E], /, *, kind: type[X]) -> None:
        self._failure: Final[Err[E]] = failure
        self._kind: Final[type[X]] = kind

    @overload
    def __or__[U, F = Never](
        self: _OnErr[X, X], handle: Callable[[X], Ok[U] | Err[F] | U]
    ) -> Ok[U] | Err[F]: ...

    @overload
    def __or__[U, F = Never, Rest = Never](
        self: _OnErr[X | Rest, X], handle: Callable[[X], Ok[U] | Err[F] | U]
    ) -> Ok[U] | Err[F | Rest]: ...

    def __or__[U, F, Rest](
        self: _OnErr[X | Rest, X], handle: Callable[[X], Ok[U] | Err[F] | U]
    ) -> Ok[U] | Err[F | Rest]:
        match _split(self._failure, kind=self._kind):
            case Ok(caught):
                return outcome(handle(caught))
            case uncaught:
                return uncaught


def _error(found: Err[object]) -> object:
    return found.error


type Result[T, E] = Ok[T] | Err[E]


def _settled(found: object) -> TypeIs[Result[object, object]]:
    return isinstance(found, Ok | Err)


@overload
def outcome[T, E](found: Result[T, E] | T, /) -> Result[T, E]: ...


@overload
def outcome[T, E: DataclassInstance](
    found: T | None, /, *, otherwise: E
) -> Result[T, E]: ...


def outcome(
    found: object, /, *, otherwise: object = None
) -> Result[object, object]:
    if otherwise is not None:
        return Ok(found) if found is not None else Err(otherwise)
    if _settled(found):
        return found
    return Ok(found)


class _Failing[X](Protocol):
    def __call__[**P, T](
        self, work: Callable[P, T | X]
    ) -> Callable[P, Result[T, X]]: ...


def failing[X: DataclassInstance](kind: type[X], /) -> _Failing[X]:
    def decorate[**P, T](work: Callable[P, T | X]) -> Callable[P, Result[T, X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Result[T, X]:
            match _split(Err(work(*args, **kwargs)), kind=kind):
                case Ok(failure):
                    return Err(failure)
                case returned:
                    return Ok(returned.error)

        return made

    return decorate


def _unless_failed[K, F](seen: Result[object, F], *, kept: K) -> K | Err[F]:
    match seen:
        case Err() as failure:
            return failure
        case _:
            return kept


def _through_failure[T, E](
    found: Iterable[Result[T, E]],
) -> Iterator[Result[T, E]]:
    for item in found:
        yield item
        if isinstance(item, Err):
            return


def collected[T, E](found: Iterable[Result[T, E]]) -> Result[FrozenList[T], E]:
    items = FrozenList(_through_failure(found))
    match next(reversed(items), None):
        case Err() as failure:
            return failure
        case _:
            return Ok(
                FrozenList(item.value for item in items if isinstance(item, Ok))
            )


@final
@record
class Partition[T, E]:
    values: FrozenList[T]
    errors: FrozenList[E]


def partitioned[T, E](found: Iterable[Result[T, E]]) -> Partition[T, E]:
    items = FrozenList(found)
    return Partition(
        values=FrozenList(item.value for item in items if isinstance(item, Ok)),
        errors=FrozenList(
            item.error for item in items if isinstance(item, Err)
        ),
    )
