from collections.abc import Callable
from pathlib import Path

from std.effect import Effect, Scope, Steps, do
from std.files import FileKind, file_kind, renamed, temp_directory
from std.result import Err

type Install[E] = Callable[[Path], Effect[None, E]]


def publish(stage: Path, target: Path) -> Effect[None, OSError]:
    @do
    def recover(error: OSError) -> Steps[None, OSError]:
        match (yield from file_kind(target) | Err(error)):
            case FileKind.DIRECTORY:
                return
            case _:
                yield from Err(error)

    return renamed(stage, to=target) | recover


@do
def staged_install[E](
    target: Path, install: Install[E]
) -> Steps[None, E | OSError, Scope]:
    stage = yield from temp_directory(
        inside=target.parent, prefix=f".{target.name}-"
    )
    yield from install(stage)
    yield from publish(stage, target)
