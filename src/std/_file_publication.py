from collections.abc import Callable
from contextlib import ExitStack
from logging import getLogger
from pathlib import Path
from stat import S_IRWXG, S_IRWXO, S_IRWXU, S_ISREG
from tempfile import NamedTemporaryFile


def _replacement_mode(path: Path, stage: Path) -> None:
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return
    if S_ISREG(mode):
        stage.chmod(mode & (S_IRWXU | S_IRWXG | S_IRWXO))


def _discard_stage(stage: Path, *, unlink: Callable[[Path], None]) -> None:
    try:
        unlink(stage)
    except OSError as error:
        getLogger(__name__).warning(
            "Could not remove staging file %s: %s", stage, error
        )


def publish_bytes(
    path: Path,
    data: bytes,
    *,
    exclusive: bool,
    unlink: Callable[[Path], None] = Path.unlink,
) -> None:
    with (
        ExitStack() as cleanup,
        NamedTemporaryFile(dir=path.parent, delete=False) as temporary,
    ):
        stage = Path(temporary.name)
        _ = cleanup.callback(_discard_stage, stage, unlink=unlink)
        _ = temporary.write(data)
        temporary.close()
        if exclusive:
            path.hardlink_to(stage)
        else:
            _replacement_mode(path, stage)
            _ = stage.replace(path)
            _ = cleanup.pop_all()
