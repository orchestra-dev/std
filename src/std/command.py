import os
from asyncio import create_subprocess_exec
from asyncio.subprocess import DEVNULL, PIPE, Process
from contextlib import AsyncExitStack, asynccontextmanager
from functools import partial
from pathlib import Path
from sys import executable
from tempfile import TemporaryFile
from typing import IO, Final, Never, TypeIs, cast, final, overload, override
lazy from collections.abc import AsyncGenerator, Callable, Mapping, Sequence

from anyio import EndOfStream, open_process
lazy import anyio.abc

from std._line_framing import framed
from std._scope import finalized
from std.capabilities import Provider
from std.collections import FrozenList, FrozenOrderedDict, OrderedSequence
from std.effect import (
    Effect,
    Environment,
    Scope,
    Service,
    catching,
    effect,
    entered,
    settled,
)
from std.record import record
from std.result import Err, Ok, Result, failing
from std.stream import Stream, stream, streamed

_line_limit: Final = 1 << 20

type Argv[S: str = str] = tuple[S, ...] | list[S] | OrderedSequence[S]


@final
class _ExpectedArgumentsError(TypeError):
    @override
    def __str__(self) -> str:
        return "A command requires a nonempty argument vector of strings."


@final
@record
class _Invocation:
    argv: FrozenList[str]
    cwd: Path | None
    env: FrozenOrderedDict[str, str]


def _strings(values: Sequence[object]) -> TypeIs[Sequence[str]]:
    return all(isinstance(value, str) for value in values)


def _arguments(argv: Sequence[str], /) -> FrozenList[str]:
    match argv:
        case tuple() | list() | OrderedSequence() if (
            arguments := FrozenList(argv)
        ) and _strings(arguments):
            return arguments
        case _:
            raise _ExpectedArgumentsError


def _planned(
    argv: Sequence[str],
    /,
    *,
    cwd: Path | None,
    env: Mapping[str, str] | None,
    env_add: Mapping[str, str] | None,
) -> Effect[_Invocation, Never, Environment]:
    arguments = _arguments(argv)
    if env is not None:
        if env_add is not None:
            message = "Supply either env or env_add"
            raise TypeError(message)
        exact = _Invocation(
            argv=arguments, cwd=cwd, env=FrozenOrderedDict.of(env)
        )
        return settled(Ok(exact))
    additions = (
        FrozenOrderedDict.of(env_add)
        if env_add is not None
        else FrozenOrderedDict[str, str]()
    )

    def inherited(parent: Mapping[str, str]) -> _Invocation:
        child = FrozenOrderedDict.of({**parent, **additions})
        return _Invocation(argv=arguments, cwd=cwd, env=child)

    return Environment.need() >> inherited


@final
@record
class Exited:
    argv: FrozenList[str]
    status: int
    stdout: bytes
    stderr: bytes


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
    stdout: str = ""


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


def _input(stdin: bytes | str | None) -> bytes | None:
    return stdin.encode() if isinstance(stdin, str) else stdin


@asynccontextmanager
async def _running(
    invocation: _Invocation,
    *,
    stdin: bytes | None,
    output: int | IO[bytes] | None,
) -> AsyncGenerator[Process]:
    process = await create_subprocess_exec(
        *invocation.argv,
        cwd=invocation.cwd,
        env=invocation.env,
        stdin=PIPE if stdin is not None else DEVNULL,
        stdout=output,
        stderr=output,
    )
    try:
        yield process
    finally:
        await _ended(process)


@catching(OSError)
async def _captured(
    invocation: _Invocation, *, stdin: bytes | str | None
) -> Exited:
    given = _input(stdin)
    async with _running(invocation, stdin=given, output=PIPE) as process:
        stdout, stderr = await process.communicate(given)
        status = await process.wait()
    return Exited(
        argv=invocation.argv, status=status, stdout=stdout, stderr=stderr
    )


@overload
def executed[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
    stdin: bytes | str | None = None,
) -> Effect[Exited, OSError]: ...


@overload
def executed[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[Exited, OSError, Environment]: ...


def executed[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[Exited, OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)
    return planned >> partial(_captured, stdin=stdin)


@catching(OSError)
async def _status(invocation: _Invocation, *, stdin: bytes | str | None) -> int:
    given = _input(stdin)
    async with _running(invocation, stdin=given, output=None) as process:
        _ = await process.communicate(given)
        return await process.wait()


@overload
def command_status[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
    stdin: bytes | str | None = None,
) -> Effect[int, OSError]: ...


@overload
def command_status[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[int, OSError, Environment]: ...


def command_status[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[int, OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)
    return planned >> partial(_status, stdin=stdin)


@failing(CommandFailed)
def _ok_on_zero(exited: Exited) -> Finished | CommandFailed:
    stdout, stderr = _text(exited.stdout), _text(exited.stderr)
    if exited.status != 0:
        return CommandFailed(
            argv=exited.argv, status=exited.status, stdout=stdout, stderr=stderr
        )
    return Finished(argv=exited.argv, stdout=stdout, stderr=stderr)


@overload
def command[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
    stdin: bytes | str | None = None,
) -> Effect[Finished, CommandFailed | OSError]: ...


@overload
def command[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[Finished, CommandFailed | OSError, Environment]: ...


def command[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[Finished, CommandFailed | OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)
    return planned >> partial(_captured, stdin=stdin) >> _ok_on_zero


async def _closed(process: anyio.abc.Process) -> None:
    if process.returncode is None:
        process.kill()
    await finalized(process.aclose())


def _failed(
    errors: IO[bytes], invocation: _Invocation, *, status: int
) -> Err[CommandFailed]:
    _ = errors.seek(0)
    return Err(
        CommandFailed(
            argv=invocation.argv, status=status, stderr=_text(errors.read())
        )
    )


@stream
async def _lines(
    errors: IO[bytes],
    /,
    *,
    invocation: _Invocation,
) -> AsyncGenerator[Result[str, CommandFailed | LineTooLong | OSError]]:
    try:
        process = await open_process(
            invocation.argv,
            cwd=invocation.cwd,
            env=invocation.env,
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
        yield _failed(errors, invocation, status=status)


@final
class _ErrorOutput(Service[IO[bytes]]): ...


@overload
def command_lines[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError]: ...


@overload
def command_lines[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError, Environment]: ...


def command_lines[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)

    def lines(
        invocation: _Invocation,
    ) -> Stream[str, CommandFailed | LineTooLong | OSError]:
        errors = entered(TemporaryFile, catching=OSError)
        with_errors = Provider(_ErrorOutput.built_by(errors))
        return with_errors(
            streamed(_ErrorOutput.need())
            >> partial(_lines, invocation=invocation)
        )

    return streamed(planned) >> lines


@effect(failing=CommandFailed)
async def _logged_status(
    process: Process, *, requested: _Invocation
) -> CommandFailed | None:
    status = await process.wait()
    if status != 0:
        return CommandFailed(argv=requested.argv, status=status, stderr="")
    return None


@final
class _LoggedChild(Service[Process]): ...


@overload
def command_logged[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
) -> Effect[None, CommandFailed | OSError]: ...


@overload
def command_logged[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
) -> Effect[None, CommandFailed | OSError, Environment]: ...


def command_logged[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
) -> Effect[None, CommandFailed | OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)

    def logged(
        invocation: _Invocation,
    ) -> Effect[None, CommandFailed | OSError]:
        return _logged(
            invocation,
            requested=invocation,
            output_file=partial(log.open, "ab"),
        )

    return planned >> logged


def _logged(
    invocation: _Invocation,
    *,
    requested: _Invocation,
    output_file: Callable[[], IO[bytes]],
) -> Effect[None, CommandFailed | OSError]:
    def launch(output: IO[bytes]) -> Effect[Process, OSError, Scope]:
        return entered(
            partial(_running, invocation, stdin=None, output=output),
            catching=OSError,
        )

    opened = entered(output_file, catching=OSError)
    with_child = Provider(_LoggedChild.built_by(opened >> launch))
    return with_child(
        _LoggedChild.need() >> partial(_logged_status, requested=requested)
    )


_launcher: Final = Path(__file__).with_name("_launch.py")


def _create_log(path: str, flags: int) -> int:
    return os.open(path, flags, 0o644)


@effect
async def _spawn(
    worker: _Invocation, *, log: Path
) -> Result[None, CommandFailed | OSError]:
    env = worker.env
    match env.get("LC_ALL"):
        case None:
            locale = "absent"
        case "":
            locale = "empty"
        case _:
            locale = "keep"
    args = (executable, "-I", "-S", str(_launcher), locale, *worker.argv)
    launch_env = (
        env if locale == "keep" else env | FrozenOrderedDict((("LC_ALL", "C"),))
    )
    invocation = _Invocation(
        argv=FrozenList(args), cwd=worker.cwd, env=launch_env
    )
    return await _logged(
        invocation,
        requested=worker,
        output_file=partial(open, log, "ab", opener=_create_log),
    )


@overload
def detached[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: Mapping[str, str],
    env_add: None = None,
) -> Effect[None, CommandFailed | OSError]: ...


@overload
def detached[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
) -> Effect[None, CommandFailed | OSError, Environment]: ...


def detached[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
) -> Effect[None, CommandFailed | OSError, Environment]:
    planned = _planned(argv, cwd=cwd, env=env, env_add=env_add)
    return planned >> partial(_spawn, log=log)
