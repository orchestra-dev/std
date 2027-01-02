from __future__ import annotations

from collections.abc import Callable
from os import getpid
from typing import Annotated, Final, Never, final

from std.collections import FrozenOrderedDict
from std.effect import Effect, settled
from std.record import record
from std.result import Ok, Result
from tests.moved_steps import WORK, logged, worked

type Moved = bool


@final
class Refusing[T]:
    @classmethod
    def __class_getitem__(cls, item: object) -> Never:
        raise TypeError(item)


def moved(main: int) -> bool:
    _ = worked(WORK)
    return getpid() != main


def as_result(main: int) -> Result[bool, Never]:
    return Ok(moved(main))


def optional(main: int) -> bool | None:
    _ = worked(WORK)
    return getpid() != main


def aliased(main: int) -> Moved:
    _ = worked(WORK)
    return getpid() != main


@logged
def wrapped(main: int) -> Moved:
    return moved(main)


def beside_a_refusing_parameter(
    main: int,
    *,
    beside: Refusing[int] | None = None,
) -> bool:
    return moved(main) or beside is not None


def as_effect(main: int) -> Effect[bool, Never]:
    place = moved(main)
    return settled(Ok(place))


def as_result_or_effect(main: int) -> Result[bool, Never] | Effect[bool, Never]:
    place = moved(main)
    return settled(Ok(place))


def refusing(main: int) -> Refusing[bool] | bool:
    _ = worked(WORK)
    return getpid() != main


def raising(main: int) -> Annotated[bool, 1 / 0]:
    _ = worked(WORK)
    return getpid() != main


@final
@record
class Mover:
    work: int

    def moved(self, main: int) -> Moved:
        _ = worked(self.work)
        return getpid() != main


DECLARED: Final = FrozenOrderedDict[str, Callable[[int], object]](
    ("plain", moved),
    ("result", as_result),
    ("union", optional),
    ("alias", aliased),
    ("wrapped", wrapped),
    ("bound method", Mover(work=WORK).moved),
    ("unresolved parameter", beside_a_refusing_parameter),
    ("effect", as_effect),
    ("result or effect", as_result_or_effect),
    ("unresolved return", refusing),
    ("return that raises while resolving", raising),
)
