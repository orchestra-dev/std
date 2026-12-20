from abc import ABC, abstractmethod
from typing import Never, final, override


class NeedsBody(ABC):
    @abstractmethod
    def __call__(self, body: Never, /) -> object: ...


@final
class _MissingBodyError(TypeError):
    @override
    def __str__(self) -> str:
        return "Supply the body before piping."


def require_body(candidate: object) -> None:
    if isinstance(candidate, NeedsBody):
        raise _MissingBodyError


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
