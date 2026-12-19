import os
from asyncio import sleep
from enum import Enum, auto
from errno import EIO
from functools import partial
from os import O_CREAT, O_RDWR, close, rename, stat_result
from os.path import ALLOW_MISSING, realpath
from pathlib import Path
from shutil import rmtree
from stat import S_ISDIR, S_ISREG
from tempfile import mkdtemp
from typing import Final, Literal, Never, assert_never, final, overload
lazy from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock

from std import _blocking, _file_publication
from std.effect import Effect, Ending, Scope, effect
from std.record import record
from std.result import Err, Ok, Result
from std.schema import Malformed
from std.stream import PipelineStep, step
lazy from std.codec import decode_text, toml
lazy from std.codec._model import typed_value

_poll_seconds: Final = 0.05


@final
@record
class Held:
    path: Path


def _tried(
    descriptor: int, *, path: Path, shared: bool
) -> Result[None, Held | OSError]:
    mode = LOCK_SH if shared else LOCK_EX
    try:
        flock(descriptor, mode | LOCK_NB)
    except BlockingIOError:
        return Err(Held(path=path))
    except OSError as error:
        return Err(error)
    return Ok(None)


def _opened_lock(path: Path, *, shared: bool) -> Result[int, Held | OSError]:
    descriptor = os.open(path, O_RDWR | O_CREAT, 0o644)
    match _tried(descriptor, path=path, shared=shared):
        case Ok():
            return Ok(descriptor)
        case failure:
            close(descriptor)
            return Err(failure.error)


@effect
async def _waited(
    descriptor: int, *, path: Path, shared: bool
) -> Result[None, Held | OSError]:
    while True:
        tried = _tried(descriptor, path=path, shared=shared)
        if not (isinstance(tried, Err) and isinstance(tried.error, Held)):
            return tried
        await sleep(_poll_seconds)


def _closed_lock(descriptor: int, _: Ending) -> Effect[None, Never]:
    return _blocking.call(partial(close, descriptor))


def locked(
    path: Path, /, *, shared: bool = False, wait: bool = True
) -> Effect[None, Held | OSError, Scope]:
    if not wait:
        tried = _blocking.call(
            partial(_opened_lock, path, shared=shared), catching=OSError
        )
        return tried.released(by=_closed_lock) >> Ok(None)
    opened = _blocking.call(
        partial(os.open, path, O_RDWR | O_CREAT, 0o644), catching=OSError
    )
    return opened.released(by=_closed_lock) >> partial(
        _waited, path=path, shared=shared
    )


def allocate_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError]:
    return (
        _blocking.call(
            partial(mkdtemp, prefix=prefix, dir=inside), catching=OSError
        )
        >> Path
    )


def _removed_directory(path: Path, _: Ending) -> Effect[None]:
    return _blocking.call(partial(rmtree, path, ignore_errors=True))


def temp_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError, Scope]:
    return allocate_directory(prefix=prefix, inside=inside).released(
        by=_removed_directory
    )


def renamed(path: Path, /, *, to: Path) -> Effect[None, OSError]:
    return _blocking.call(partial(rename, path, to), catching=OSError)


def _unlinked(path: Path, /) -> Effect[None, OSError]:
    return _blocking.call(path.unlink, catching=OSError)


unlinked: Final = step(_unlinked)


def _ensured_directory(path: Path, /) -> Effect[None, OSError]:
    make = partial(path.mkdir, parents=True, exist_ok=True)
    return _blocking.call(make, catching=OSError)


ensured_directory: Final = step(_ensured_directory)


def _resolved_path(path: Path, /) -> Effect[Path, OSError]:
    resolve = partial(realpath, path, strict=ALLOW_MISSING)
    return _blocking.call(resolve, catching=OSError) >> Path


resolved_path: Final = step(_resolved_path)


class FileKind(Enum):
    REGULAR = auto()
    DIRECTORY = auto()
    OTHER = auto()


def file_stat(
    path: Path, /, *, follow_symlinks: bool
) -> Effect[stat_result, OSError]:
    observe = partial(path.stat, follow_symlinks=follow_symlinks)
    return _blocking.call(observe, catching=OSError)


def _kind(info: stat_result) -> FileKind:
    if S_ISREG(info.st_mode):
        return FileKind.REGULAR
    if S_ISDIR(info.st_mode):
        return FileKind.DIRECTORY
    return FileKind.OTHER


def file_kind(path: Path, /) -> Effect[FileKind, OSError]:
    return file_stat(path, follow_symlinks=True) >> _kind


def _read_bytes(path: Path, /) -> Effect[bytes, OSError]:
    return _blocking.call(path.read_bytes, catching=OSError)


read_bytes: Final = step(_read_bytes)


def _append(path: Path, data: bytes) -> None:
    with path.open("ab", buffering=0) as handle:
        if handle.write(data) != len(data):
            raise OSError(EIO, "short append", path)


type WriteMode = Literal["truncate", "append", "exclusive", "replace"]


def _write_bytes(
    target: Path, data: bytes, /, *, mode: WriteMode
) -> Effect[None, OSError]:
    match mode:
        case "truncate":
            return _blocking.call(
                partial(target.write_bytes, data), catching=OSError
            ) >> Ok(None)
        case "append":
            return _blocking.call(
                partial(_append, target, data), catching=OSError
            )
        case "exclusive" | "replace":
            return _blocking.call(
                partial(
                    _file_publication.publish_bytes,
                    target,
                    data,
                    exclusive=mode == "exclusive",
                ),
                catching=OSError,
            )
        case _:
            assert_never(mode)


_NO_DATA: Final = sentinel("_NO_DATA")


@overload
def write_bytes(
    path: Path, /, *, mode: WriteMode = "truncate"
) -> PipelineStep[bytes, Effect[None, OSError]]: ...


@overload
def write_bytes(
    path: Path, data: bytes, /, *, mode: WriteMode = "truncate"
) -> Effect[None, OSError]: ...


def write_bytes(
    path: Path,
    data: bytes | _NO_DATA = _NO_DATA,
    /,
    *,
    mode: WriteMode = "truncate",
) -> PipelineStep[bytes, Effect[None, OSError]] | Effect[None, OSError]:
    if data is _NO_DATA:
        return step(partial(_write_bytes, path, mode=mode))
    return _write_bytes(path, data, mode=mode)


def _decoded_at[T](
    contents: bytes, *, path: Path, schema: type[T]
) -> Result[T, Malformed]:
    decoded = (
        decode_text(contents)
        >> toml.decode
        >> partial(typed_value, target=schema, origin="TOML")
    )
    return decoded.failing_as(partial(Malformed.at, origin=str(path)))


def read_toml[T](
    path: Path, schema: type[T], /
) -> Effect[T, Malformed | OSError]:
    return read_bytes(path) >> partial(_decoded_at, path=path, schema=schema)


def _size(info: stat_result) -> int:
    return info.st_size


def file_size(path: Path, /) -> Effect[int, OSError]:
    return file_stat(path, follow_symlinks=True) >> _size
