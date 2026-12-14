import os
from asyncio import sleep
from functools import partial
from os import O_CREAT, O_RDWR, close, stat_result
from pathlib import Path
from shutil import rmtree
from tempfile import mkdtemp
from typing import Final, final
lazy from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
lazy from os import PathLike

from std.effect import Effect, IndependentRead, Scope, effect, threaded
from std.record import record
from std.result import Err, Ok, Result
from std.schema import Malformed
lazy from std.decode import decoded_toml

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


@effect
async def _taken(
    descriptor: int, *, path: Path, shared: bool, wait: bool
) -> Result[None, Held | OSError]:
    while True:
        tried = _tried(descriptor, path=path, shared=shared)
        if not (
            wait and isinstance(tried, Err) and isinstance(tried.error, Held)
        ):
            return tried
        await sleep(_poll_seconds)


def locked(
    path: str | PathLike[str], /, *, shared: bool = False, wait: bool = True
) -> Effect[None, Held | OSError, Scope]:
    opened = threaded(
        partial(os.open, path, O_RDWR | O_CREAT, 0o644), catching=OSError
    )
    taken = partial(_taken, path=Path(path), shared=shared, wait=wait)
    held = opened.released(
        by=lambda descriptor, _: threaded(partial(close, descriptor))
    )
    return held >> taken


def temp_directory(*, prefix: str = "std-") -> Effect[Path, OSError, Scope]:
    made = threaded(partial(mkdtemp, prefix=prefix), catching=OSError) >> Path
    return made.released(
        by=lambda path, _: threaded(partial(rmtree, path, ignore_errors=True))
    )


def _decoded_at[T](
    contents: bytes, *, path: Path, schema: type[T]
) -> Result[T, Malformed]:
    return decoded_toml(contents, schema).failing_as(
        partial(Malformed.at, origin=str(path))
    )


def read_toml[T](
    path: str | PathLike[str], schema: type[T], /
) -> Effect[T, Malformed | OSError]:
    found = Path(path)
    read = threaded(found.read_bytes, catching=OSError)
    return read >> partial(_decoded_at, path=found, schema=schema)


def _file_size(path: Path, /) -> Effect[int, OSError]:
    return threaded(path.stat, catching=OSError) >> _size


def _size(info: stat_result) -> int:
    return info.st_size


file_size: Final = IndependentRead(build=_file_size)
