from asyncio import Event, get_running_loop
from contextlib import suppress
from functools import partial
from io import BytesIO
from os import close, killpg, read, write
from select import PIPE_BUF
from signal import SIGKILL
from sys import platform
from typing import IO, Final
lazy from collections.abc import AsyncGenerator, Callable
lazy from os import pidfd_open
lazy from subprocess import Popen

from std._scope import finalized
from std.capabilities import retry
from std.consumers import NoMatch
from std.effect import Effect
from std.result import Err, Ok, Result, raised
from std.schedule import Spaced

_wait_for_exit: Final = retry(on=NoMatch)[Spaced(seconds=0.01)]


async def _ready(descriptor: int, *, writing: bool = False) -> None:
    loop = get_running_loop()
    ready = Event()
    register = loop.add_writer if writing else loop.add_reader
    remove = loop.remove_writer if writing else loop.remove_reader
    register(descriptor, ready.set)
    try:
        _ = await ready.wait()
    finally:
        _ = remove(descriptor)


async def chunks(pipe: IO[bytes]) -> AsyncGenerator[bytes]:
    descriptor = pipe.fileno()
    while True:
        await _ready(descriptor)
        if not (chunk := read(descriptor, 64 * 1024)):
            return
        yield chunk


async def drained(pipe: IO[bytes] | None) -> bytes:
    if pipe is None:
        return b""
    output = BytesIO()
    async for chunk in chunks(pipe):
        _ = output.write(chunk)
    return output.getvalue()


async def fed(pipe: IO[bytes] | None, data: bytes | None) -> None:
    if pipe is None:
        return
    payload = data or b""
    with pipe, suppress(BrokenPipeError):
        descriptor = pipe.fileno()
        for start in range(0, len(payload), PIPE_BUF):
            await _ready(descriptor, writing=True)
            _ = write(descriptor, payload[start : start + PIPE_BUF])


async def _exited(descriptor: int) -> None:
    try:
        await _ready(descriptor)
    finally:
        close(descriptor)


def _polled(child: Popen[bytes]) -> Result[int, NoMatch]:
    status = child.poll()
    return Ok(status) if status is not None else Err(NoMatch())


async def waited(child: Popen[bytes]) -> int:
    if child.returncode is not None:
        return child.returncode
    if platform == "linux":
        with suppress(OSError, ImportError):
            await _exited(pidfd_open(child.pid))
            return child.wait()
    poll = Effect(partial(_polled, child))
    return raised(await _wait_for_exit(poll))


def killed(child: Popen[bytes]) -> None:
    child.kill()


def group_killed(child: Popen[bytes]) -> None:
    killpg(child.pid, SIGKILL)


async def ended(
    child: Popen[bytes],
    *,
    kill: Callable[[Popen[bytes]], None],
) -> None:
    if child.returncode is not None:
        return
    with suppress(ProcessLookupError):
        kill(child)
    await finalized(waited(child))
