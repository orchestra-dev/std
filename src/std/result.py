from typing import Final, final, override
lazy from collections.abc import Callable, Iterable, Iterator, Sequence

from std.collections import FrozenList
from std.record import record


@final
class Ok[T]:
    __slots__: Sequence[str] = ("_value",)

    def __init__(self, *, value: T) -> None:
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
        return f"Ok(value={self._value!r})"


def _value(found: Ok[object]) -> object:
    return found.value


@final
class Err[E]:
    __slots__: Sequence[str] = ("_error",)

    def __init__(self, *, error: E) -> None:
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
        return f"Err(error={self._error!r})"


def _error(found: Err[object]) -> object:
    return found.error


type Result[T, E] = Ok[T] | Err[E]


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
                value=FrozenList(
                    item.value for item in items if isinstance(item, Ok)
                )
            )


def mapped[T, U, E](
    result: Result[T, E], *, change: Callable[[T], U]
) -> Result[U, E]:
    match result:
        case Ok(value=value):
            return Ok(value=change(value))
        case failure:
            return failure


def chained[T, U, E, F](
    result: Result[T, E], *, step: Callable[[T], Result[U, F]]
) -> Result[U, E | F]:
    match result:
        case Ok(value=value):
            return step(value)
        case failure:
            return failure


def recovered[T, U, E, F](
    result: Result[T, E], *, handle: Callable[[E], Result[U, F]]
) -> Result[T | U, F]:
    match result:
        case Err(error=error):
            return handle(error)
        case success:
            return success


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
