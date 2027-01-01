from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import Never, Protocol, final, overload, override


class NeedsBody(ABC):
    @abstractmethod
    def __call__(self, body: Never, /) -> object: ...


@final
class _MissingBodyError(TypeError):
    @override
    def __str__(self) -> str:
        return "Supply the body before piping."


class Ready[A, **P, T](Protocol):
    @overload
    def __call__(self, value: A, /) -> T: ...

    @overload
    def __call__(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T: ...


class TakesSettings(ABC):
    __slots__: Sequence[str] = ()

    @abstractmethod
    def __call__(self, *args: Never, **kwargs: Never) -> object: ...


class NeedsSettings(TakesSettings, ABC):
    __slots__: Sequence[str] = ()


@final
class _MissingSettingsError(TypeError):
    @override
    def __str__(self) -> str:
        return "Supply the step's settings before piping."


def require_body(candidate: object) -> None:
    if isinstance(candidate, NeedsBody):
        raise _MissingBodyError
    if isinstance(candidate, NeedsSettings):
        raise _MissingSettingsError


@final
class _ExpectedStepError(TypeError):
    @override
    def __str__(self) -> str:
        return "Expected a step that accepts an input."


def require_callable(body: object, /) -> None:
    require_body(body)
    if not callable(body):
        raise _ExpectedStepError


def require_step(body: object, pipeline: type[object], /) -> None:
    if not isinstance(body, pipeline):
        require_callable(body)
