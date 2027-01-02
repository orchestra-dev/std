from contextvars import ContextVar
from typing import Final, TypeIs, final
lazy from collections.abc import Awaitable, Iterator, Sequence

from std._scope import Opened, within
from std.collections import FrozenOrderedDict
from std.result import Err, Ok, Result


@final
class Key[T]:
    __slots__: Sequence[str] = ("shape", "tag")

    def __init__(self, *, tag: type, shape: type[T] | None = None) -> None:
        self.tag: Final[type] = tag
        self.shape: Final[type | None] = shape

    @property
    def identity(self) -> tuple[int, int]:
        return id(self.tag), id(self.shape)

    def found(self) -> T:
        services = current.get()
        match services.get(self.identity):
            case _Binding() as found if _matches(found, self):
                return found.implementation
            case _:
                raise LookupError(self.tag)

    def requested(self) -> Ok[T]:
        return Ok(self.found())


@final
class _Binding[T]:
    __slots__: Sequence[str] = ("_implementation", "_key")

    def __init__(self, key: Key[T], implementation: T) -> None:
        self._key: Final[Key[object]] = key
        self._implementation: Final[T] = implementation

    @property
    def identity(self) -> tuple[int, int]:
        return self._key.identity

    @property
    def implementation(self) -> T:
        return self._implementation


def _matches[T](found: _Binding[object], key: Key[T]) -> TypeIs[_Binding[T]]:
    return found.identity == key.identity


type Services = FrozenOrderedDict[tuple[int, int], _Binding[object]]


@final
class Build[E]:
    __slots__: Sequence[str] = ("_build", "_key")

    def __init__[T](
        self,
        *,
        key: Key[T],
        build: Awaitable[Result[T, E]],
    ) -> None:
        self._key: Final[Key[object]] = key
        self._build: Final[Awaitable[Result[object, E]]] = build

    def tags(self) -> Iterator[type]:
        yield self._key.tag

    async def services(self, scope: Opened) -> Result[Services, E]:
        match await within(scope, found=self._build):
            case Ok(implementation):
                binding = _Binding(self._key, implementation)
                return Ok(FrozenOrderedDict.of({binding.identity: binding}))
            case failure:
                return Err(failure.error)


empty: Final[Services] = FrozenOrderedDict()
current: Final[ContextVar[Services]] = ContextVar(
    "_provided_services", default=empty
)
