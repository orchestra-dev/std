import os
from asyncio import sleep
from functools import partial
from os import O_CREAT, O_RDWR, close
from pathlib import Path
from shutil import rmtree
from tempfile import mkdtemp
from typing import Final, final
lazy from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
lazy from os import PathLike

from std.effect import Effect, Ending, Scope, effect, threaded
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
        partial(os.open, path, O_RDWR | O_CREAT, 0o644), catch=OSError
    )
    taken = partial(_taken, path=Path(path), shared=shared, wait=wait)
    held = opened.released(
        by=lambda descriptor, _: threaded(partial(close, descriptor))
    )
    return held >> taken


def _removing(path: Path, _: Ending) -> Effect[None]:
    return threaded(partial(rmtree, path, ignore_errors=True))


def temp_directory(*, prefix: str = "std-") -> Effect[Path, OSError, Scope]:
    made = threaded(partial(mkdtemp, prefix=prefix), catch=OSError) >> Path
    return made.released(by=_removing)


def _decoded_at[T](
    contents: bytes, *, path: Path, schema: type[T]
) -> Result[T, Malformed]:
    return decoded_toml(contents, schema=schema).failing_as(
        partial(Malformed.at, origin=str(path))
    )


def read_toml[T](
    path: Path, schema: type[T], /
) -> Effect[T, Malformed | OSError]:
    read = threaded(path.read_bytes, catch=OSError)
    return read >> partial(_decoded_at, path=path, schema=schema)
