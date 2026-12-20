from contextvars import ContextVar
from typing import Final, Never, TypeIs, final
lazy from collections.abc import Awaitable, Iterator, Sequence

from std._scope import Opened, within
from std.collections import FrozenOrderedDict
from std.result import Err, Ok, Result


@final
class Binding[A]:
    __slots__: Sequence[str] = ("_implementation", "_shape", "_tag")

    def __init__(
        self, *, tag: type, shape: type | None, implementation: A
    ) -> None:
        self._tag: Final[type] = tag
        self._shape: Final[type | None] = shape
        self._implementation: Final[A] = implementation

    @property
    def tag(self) -> type:
        return self._tag

    @property
    def shape(self) -> type | None:
        return self._shape

    @property
    def implementation(self) -> A:
        return self._implementation


type Services = FrozenOrderedDict[type, Binding[object]]


@final
class Build[E]:
    __slots__: Sequence[str] = ("_build", "_shape", "_tag")

    def __init__(
        self,
        *,
        tag: type,
        build: Awaitable[Result[object, E]],
        shape: type | None = None,
    ) -> None:
        self._tag: Final[type] = tag
        self._build: Final[Awaitable[Result[object, E]]] = build
        self._shape: Final[type | None] = shape

    def tags(self) -> Iterator[type]:
        yield self._tag

    async def services(self, scope: Opened) -> Result[Services, E]:
        match await within(scope, found=self._build):
            case Ok(implementation):
                return Ok(
                    _serving(implementation, tag=self._tag, shape=self._shape)
                )
            case failure:
                return Err(failure.error)


empty: Final[Services] = FrozenOrderedDict()
current: Final[ContextVar[Services]] = ContextVar(
    "_provided_services", default=empty
)


def _serves_capability[T](
    found: Binding[object], *, tag: type, shape: type[T]
) -> TypeIs[Binding[T]]:
    return found.tag is tag and found.shape is shape


def requested[T](tag: type, *, shape: type[T]) -> Result[T, Never]:
    services = current.get()
    match services.get(tag):
        case Binding() as found if _serves_capability(
            found, tag=tag, shape=shape
        ):
            return Ok(found.implementation)
        case _:
            raise LookupError(tag)


def _serving(
    implementation: object, *, tag: type, shape: type | None
) -> Services:
    return FrozenOrderedDict.of({
        tag: Binding(tag=tag, shape=shape, implementation=implementation)
    })
