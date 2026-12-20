from collections.abc import Callable
from pathlib import Path
from typing import Final, final

from std.capabilities import capability
from std.effect import Effect, Scope, Steps, do
from std.files import FileKind, file_kind, renamed, temp_directory
from std.result import Err

type Install[E] = Callable[[Path], Effect[None, E]]


def publish(folder: Path, target: Path) -> Effect[None, OSError]:
    @do
    def recover(error: OSError) -> Steps[None, OSError]:
        match (yield from file_kind(target) | Err(error)):
            case FileKind.DIRECTORY:
                return
            case _:
                yield from Err(error)

    return renamed(folder, to=target) | recover


@final
class Stage: ...


stage: Final = capability(Stage, Path)


def beside(target: Path) -> Effect[Path, OSError, Scope]:
    return temp_directory(inside=target.parent, prefix=f".{target.name}-")


def staged_install[E](
    target: Path, install: Install[E]
) -> Effect[None, E | OSError]:
    @do
    def build(destination: Path) -> Steps[None, E | OSError, Stage]:
        folder = yield from stage
        yield from install(folder)
        yield from publish(folder, destination)

    return target >> stage[beside](build)
