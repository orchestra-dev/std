from concurrent.futures import Future
from functools import partial, wraps
from itertools import chain
from types import NotImplementedType
from typing import (
    Final,
    Never,
    Protocol,
    TypeIs,
    assert_never,
    final,
    overload,
    override,
)
lazy from collections.abc import (
    Callable,
    Generator,
    Iterable,
    Iterator,
    Sequence,
)

lazy from _typeshed import DataclassInstance

from std._steps import require_body
from std.collections import FrozenList
from std.record import error, record


class ReflectedShift(Protocol):
    def __rrshift__(self, source: Never, /) -> object: ...


@final
class Ok[T, E = Never]:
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

    def __iter__(self) -> Generator[Err[E, object], None, T]:
        yield from ()
        return self._value

    def __await__(self) -> Generator[Never, None, Ok[T, E]]:
        yield from ()
        return self

    @overload
    def __rshift__[U, F = Never](
        self, step: Callable[[T], Result[U, F]]
    ) -> Result[U, E | F]: ...

    @overload
    def __rshift__[U, F = Never](
        self, step: Callable[[T], Result[U, F] | U] | Result[U, F]
    ) -> Result[U, E | F]: ...

    def __rshift__[U, F](
        self,
        step: Callable[[T], Result[U, F] | U] | Result[U, F] | ReflectedShift,
    ) -> Result[U, E | F] | NotImplementedType:
        require_body(step)
        if not callable(step) and not isinstance(step, (Ok, Err)):
            return NotImplemented
        return _continued(self._value, step=step)

    def __or__[U, F = Never](
        self, _: Callable[[E], Result[U, F] | U] | Result[U, F]
    ) -> Result[T | U, F]:
        return Ok(self._value)

    def __and__[U, F](self, other: Result[U, F]) -> Result[tuple[T, U], E | F]:
        match other:
            case Ok(value):
                return Ok((self._value, value))
            case failure:
                return Err(failure.error)

    def on[X](self, kind: type[X]) -> _On[T, E, X]:
        return _On(self, kind=kind)

    def merged(self) -> Ok[T | E]:
        return Ok(self._value)

    def failing_as[F](self, _: Callable[[E], F]) -> Result[T, F]:
        return Ok(self._value)

    def on_success[F = Never](
        self, step: Callable[[T], Result[object, F]]
    ) -> Result[T, E | F]:
        return _unless_failed(step(self._value), kept=self)

    def on_failure[F = Never](
        self, _: Callable[[E], Result[object, F]]
    ) -> Result[T, E | F]:
        return self


def _value(found: Ok[object, object]) -> object:
    return found.value


@final
@error
class ResumedError(Exception):
    error: object


@final
class Err[E, T = Never]:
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

    def __iter__(self) -> Generator[Err[E, object], None, T]:
        yield self
        raise ResumedError(error=self._error)

    def __await__(self) -> Generator[Never, None, Err[E, T]]:
        yield from ()
        return self

    @overload
    def __rshift__[U, F = Never](
        self, step: Callable[[T], Result[U, F]]
    ) -> Result[U, E | F]: ...

    @overload
    def __rshift__[U, F = Never](
        self, step: Callable[[T], Result[U, F] | U] | Result[U, F]
    ) -> Result[U, E | F]: ...

    def __rshift__[U, F](
        self,
        step: Callable[[T], Result[U, F] | U] | Result[U, F] | ReflectedShift,
    ) -> Result[U, E | F] | NotImplementedType:
        require_body(step)
        if not callable(step) and not isinstance(step, (Ok, Err)):
            return NotImplemented
        return Err(self._error)

    def __or__[U, F = Never](
        self, handle: Callable[[E], Result[U, F] | U] | Result[U, F]
    ) -> Result[T | U, F]:
        return _continued(self._error, step=handle)

    def __and__[U, F](self, _: Result[U, F]) -> Result[tuple[T, U], E | F]:
        return Err(self._error)

    def on[X](self, kind: type[X]) -> _On[T, E, X]:
        return _On(self, kind=kind)

    def merged(self) -> Ok[T | E]:
        return Ok(self._error)

    def failing_as[F](self, convert: Callable[[E], F]) -> Result[T, F]:
        return Err(convert(self._error))

    def on_success[F = Never](
        self, _: Callable[[T], Result[object, F]]
    ) -> Result[T, E | F]:
        return self

    def on_failure[F = Never](
        self, step: Callable[[E], Result[object, F]]
    ) -> Result[T, E | F]:
        return _unless_failed(step(self._error), kept=self)


def _continued[A, U, F](
    given: A, *, step: Callable[[A], Result[U, F] | U] | Result[U, F]
) -> Result[U, F]:
    match step:
        case Ok() | Err():
            return step
        case _:
            return outcome(step(given))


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
) -> Result[X, Rest]:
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


def _handled[U, X, F, Rest](
    error: X | Rest,
    *,
    kind: type[X],
    handle: Callable[[X], Result[U, F] | U] | Result[U, F],
) -> Result[U, F | Rest]:
    match _split(Err(error), kind=kind):
        case Ok(caught):
            return _continued(caught, step=handle)
        case uncaught:
            return Err(uncaught.error)


@final
class _On[T, E, X]:
    __slots__: Sequence[str] = ("_found", "_kind")

    def __init__(self, found: Result[T, E], /, *, kind: type[X]) -> None:
        self._found: Final[Result[T, E]] = found
        self._kind: Final[type[X]] = kind

    @overload
    def __or__[U, F = Never](
        self: _On[T, X, X],
        handle: Callable[[X], Result[U, F] | U] | Result[U, F],
    ) -> Result[T | U, F]: ...

    @overload
    def __or__[U, F = Never, Rest = Never](
        self: _On[T, X | Rest, X],
        handle: Callable[[X], Result[U, F] | U] | Result[U, F],
    ) -> Result[T | U, F | Rest]: ...

    def __or__[U, F, Rest](
        self: _On[T, X | Rest, X],
        handle: Callable[[X], Result[U, F] | U] | Result[U, F],
    ) -> Result[T | U, F | Rest]:
        return self._found | partial(_handled, kind=self._kind, handle=handle)


def _error(found: Err[object, object]) -> object:
    return found.error


type Result[T, E] = Ok[T, E] | Err[E, T]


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


def refused[E](found: E | None, /) -> Result[None, E]:
    return Err(found) if found is not None else Ok(None)


@final
@record
class Defect:
    exception: BaseException


@final
@error
class FailureError(Exception):
    error: object


def value[T](found: Result[T, Never], /) -> T:
    if isinstance(found, Ok):
        return found.value
    assert_never(found.error)


def raised[T, E](found: Result[T, E], /) -> T:
    match found:
        case Ok(value):
            return value
        case Err(Exception() as failure):
            raise failure
        case _:
            raise FailureError(error=found.error)


class Catching[X](Protocol):
    def __call__[**P, T, E = Never](
        self, work: Callable[P, Result[T, E] | T]
    ) -> Callable[P, Result[T, E | X]]: ...


def catching[X: Exception](*kinds: type[X]) -> Catching[X]:
    def decorate[**P, T, E = Never](
        work: Callable[P, Result[T, E] | T],
    ) -> Callable[P, Result[T, E | X]]:
        @wraps(work)
        def made(*args: P.args, **kwargs: P.kwargs) -> Result[T, E | X]:
            try:
                return outcome(work(*args, **kwargs))
            except kinds as error:
                return Err(error)

        return made

    return decorate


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


type Steps[T, E] = Generator[Err[E, object], None, T]


def _finishing[T, E](
    steps: Steps[T, E], *, value: Future[T]
) -> Generator[Err[E, object]]:
    value.set_result((yield from steps))


def do[**P, T, E](steps: Callable[P, Steps[T, E]]) -> Callable[P, Result[T, E]]:
    @wraps(steps)
    def made(*args: P.args, **kwargs: P.kwargs) -> Result[T, E]:
        value = Future[T]()
        running = _finishing(steps(*args, **kwargs), value=value)
        match next(running, None):
            case Err(error):
                running.close()
                return Err(error)
            case _:
                return Ok(value.result())

    return made


def _unless_failed[T, E, F](
    seen: Result[object, F], *, kept: Result[T, E]
) -> Result[T, E | F]:
    match seen:
        case Err(error):
            return Err(error)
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
        case Err(error):
            return Err(error)
        case _:
            return Ok(
                FrozenList(item.value for item in items if isinstance(item, Ok))
            )


def _each[T, U, F](
    values: Iterable[T], *, step: Callable[[T], Result[U, F]]
) -> Result[FrozenList[U], F]:
    return collected(map(step, values))


def each[T, U, F](
    step: Callable[[T], Result[U, F]],
) -> Callable[[Iterable[T]], Result[FrozenList[U], F]]:
    return partial(_each, step=step)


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
