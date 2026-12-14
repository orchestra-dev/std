from asyncio import create_subprocess_exec
from asyncio.subprocess import DEVNULL, PIPE, STDOUT
from contextlib import AsyncExitStack
from functools import partial
from tempfile import TemporaryFile
from typing import Final, cast, final
lazy from asyncio.subprocess import Process
lazy from collections.abc import AsyncGenerator, Mapping, Sequence
lazy from pathlib import Path
lazy from typing import IO

from anyio import EndOfStream, open_process
lazy import anyio.abc

from std._line_framing import framed
from std._scope import finalized
from std.collections import FrozenList
from std.effect import effect, entered
from std.record import record
from std.result import Err, Ok, Result
from std.stream import Stream, scoped, stream, streamed

_line_limit: Final = 1 << 20


@final
@record
class Finished:
    argv: FrozenList[str]
    stdout: str
    stderr: str


@final
@record
class CommandFailed:
    argv: FrozenList[str]
    status: int
    stderr: str


@final
@record
class LineTooLong:
    limit: int


async def _chunks(output: anyio.abc.ByteReceiveStream) -> AsyncGenerator[bytes]:
    while True:
        try:
            yield await output.receive(64 * 1024)
        except EndOfStream:
            return


def _text(output: bytes) -> str:
    return output.decode(errors="replace")


async def _ended(process: Process) -> None:
    if process.returncode is not None:
        return
    process.kill()
    await finalized(process.wait())


@effect
async def command(
    argv: Sequence[str],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    stdin: str | None = None,
) -> Result[Finished, CommandFailed | OSError]:
    try:
        process = await create_subprocess_exec(
            *argv,
            cwd=cwd,
            env=env,
            stdin=PIPE if stdin is not None else DEVNULL,
            stdout=PIPE,
            stderr=PIPE,
        )
    except OSError as error:
        return Err(error)
    given = stdin.encode() if stdin is not None else None
    try:
        stdout, stderr = await process.communicate(given)
        status = await process.wait()
    finally:
        await _ended(process)
    ran = FrozenList(argv)
    if status != 0:
        return Err(CommandFailed(argv=ran, status=status, stderr=_text(stderr)))
    return Ok(Finished(argv=ran, stdout=_text(stdout), stderr=_text(stderr)))


async def _closed(process: anyio.abc.Process) -> None:
    if process.returncode is None:
        process.kill()
    await finalized(process.aclose())


def _failed(
    errors: IO[bytes], argv: Sequence[str], *, status: int
) -> Err[CommandFailed]:
    _ = errors.seek(0)
    return Err(
        CommandFailed(
            argv=FrozenList(argv), status=status, stderr=_text(errors.read())
        )
    )


@stream
async def _lines(
    errors: IO[bytes],
    /,
    *,
    argv: Sequence[str],
    cwd: Path | None,
    env: Mapping[str, str] | None,
) -> AsyncGenerator[Result[str, CommandFailed | LineTooLong | OSError]]:
    try:
        process = await open_process(
            FrozenList(argv),
            cwd=cwd,
            env=env,
            stdin=DEVNULL,
            stdout=PIPE,
            stderr=errors,
        )
    except OSError as error:
        yield Err(error)
        return
    resources = AsyncExitStack()
    _ = resources.push_async_callback(_closed, process)
    try:
        output = cast("anyio.abc.ByteReceiveStream", process.stdout)
        overlong = LineTooLong(limit=_line_limit)
        async for line in framed(
            _chunks(output), _line_limit, overlong=overlong
        ):
            if isinstance(line, Err):
                await resources.aclose()
                yield line
                return
            yield line
        status = await process.wait()
    finally:
        await resources.aclose()
    if status != 0:
        yield _failed(errors, argv, status=status)


def command_lines(
    argv: Sequence[str],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError]:
    errors = entered(TemporaryFile, catching=OSError)
    lines = partial(_lines, argv=argv, cwd=cwd, env=env)
    return scoped(streamed(errors) >> lines)


@effect
async def command_logged(
    argv: Sequence[str],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> Result[None, CommandFailed | OSError]:
    try:
        output = log.open("ab")
    except OSError as error:
        return Err(error)
    with output:
        try:
            process = await create_subprocess_exec(
                *argv,
                cwd=cwd,
                env=env,
                stdin=DEVNULL,
                stdout=output,
                stderr=STDOUT,
            )
        except OSError as error:
            return Err(error)
        try:
            status = await process.wait()
        finally:
            await _ended(process)
    if status != 0:
        return Err(
            CommandFailed(argv=FrozenList(argv), status=status, stderr="")
        )
    return Ok(None)
