import os
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager
from functools import partial
from pathlib import Path
from subprocess import DEVNULL, PIPE, STDOUT, Popen
from sys import executable
from tempfile import TemporaryFile
from typing import (
    IO,
    Final,
    Literal,
    Never,
    TypedDict,
    TypeIs,
    Unpack,
    cast,
    final,
    overload,
    override,
)
lazy from collections.abc import AsyncGenerator, Callable, Mapping, Sequence

from std import _child_process
from std._line_framing import framed
from std._scope import task_group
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
    group: bool = False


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


class _Options(TypedDict, total=False, closed=True):
    cwd: Path | None
    env: Mapping[str, str] | None
    env_add: Mapping[str, str] | None
    group: bool


def _planned(
    argv: Sequence[str],
    /,
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    env_add: Mapping[str, str] | None = None,
    group: bool = False,
) -> Effect[_Invocation, Never, Environment]:
    arguments = _arguments(argv)
    if env is not None:
        if env_add is not None:
            message = "Supply either env or env_add"
            raise TypeError(message)
        exact = _Invocation(
            argv=arguments, cwd=cwd, group=group, env=FrozenOrderedDict.of(env)
        )
        return settled(Ok(exact))
    additions = (
        FrozenOrderedDict.of(env_add)
        if env_add is not None
        else FrozenOrderedDict[str, str]()
    )

    def inherited(parent: Mapping[str, str]) -> _Invocation:
        child = FrozenOrderedDict.of({**parent, **additions})
        return _Invocation(argv=arguments, cwd=cwd, group=group, env=child)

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


def _text(output: bytes) -> str:
    return output.decode(errors="replace")


CAPTURE: Final = sentinel("CAPTURE")
INHERIT: Final = sentinel("INHERIT")
DISCARD: Final = sentinel("DISCARD")
PARENT_STDERR: Final = sentinel("PARENT_STDERR")
MERGED: Final = sentinel("MERGED")


@final
@record
class ToFile:
    path: Path
    mode: Literal["truncate", "append"] = "truncate"


type _Input = bytes | str | INHERIT | None
type _Sink = CAPTURE | INHERIT | DISCARD | ToFile
type _Output = _Sink | PARENT_STDERR
type _Errors = _Sink | MERGED
type _Descriptor = int | IO[bytes] | None


def _same_file(first: Path, second: Path) -> bool:
    try:
        return first.samefile(second)
    except FileNotFoundError:
        return first.resolve() == second.resolve()


def _destination(route: _Sink, files: ExitStack) -> _Descriptor:
    match route:
        case ToFile(path=path, mode="append"):
            return files.enter_context(path.open("ab"))
        case ToFile(path=path, mode="truncate"):
            return files.enter_context(path.open("wb"))
        case _ if route is CAPTURE:
            return PIPE
        case _ if route is INHERIT:
            return None
        case _ if route is DISCARD:
            return DEVNULL
        case _:
            message = "Expected a command output route"
            raise TypeError(message)


def _input(stdin: _Input) -> tuple[int | None, bytes | None]:
    if stdin is INHERIT:
        return None, None
    match stdin:
        case None:
            return DEVNULL, None
        case str():
            return PIPE, stdin.encode()
        case _:
            return PIPE, stdin


def _started(
    invocation: _Invocation,
    *,
    stdin: int | None,
    stdout: _Descriptor,
    stderr: _Descriptor,
) -> Popen[bytes]:
    return Popen(
        invocation.argv,
        cwd=invocation.cwd,
        env=invocation.env,
        stdin=stdin,
        stdout=stdout,
        stderr=stderr,
        bufsize=0,
        start_new_session=invocation.group,
    )


@asynccontextmanager
async def _running(
    invocation: _Invocation,
    *,
    stdin: int | None = DEVNULL,
    stdout: _Descriptor = None,
    stderr: _Descriptor = None,
) -> AsyncGenerator[Popen[bytes]]:
    with _started(
        invocation, stdin=stdin, stdout=stdout, stderr=stderr
    ) as child:
        try:
            yield child
        finally:
            await _child_process.ended(child, group=invocation.group)


@catching(OSError)
async def _executed(
    invocation: _Invocation,
    *,
    stdin: _Input,
    stdout: _Output = CAPTURE,
    stderr: _Errors = CAPTURE,
) -> Exited:
    if (
        isinstance(stdout, ToFile)
        and isinstance(stderr, ToFile)
        and _same_file(stdout.path, stderr.path)
    ):
        message = "Use stderr=MERGED for a single output file"
        raise ValueError(message)
    source, given = _input(stdin)
    with ExitStack() as files:
        output = 2 if stdout is PARENT_STDERR else _destination(stdout, files)
        errors = STDOUT if stderr is MERGED else _destination(stderr, files)
        async with _running(
            invocation, stdin=source, stdout=output, stderr=errors
        ) as child:
            async with task_group() as tasks:
                out = tasks.start_soon(_child_process.drained, child.stdout)
                err = tasks.start_soon(_child_process.drained, child.stderr)
                await _child_process.fed(child.stdin, given)
            status = await _child_process.waited(child)
    return Exited(
        argv=invocation.argv,
        status=status,
        stdout=out.return_value,
        stderr=err.return_value,
    )


@overload
def executed[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    group: bool = False,
    env: Mapping[str, str],
    env_add: None = None,
    stdin: _Input = None,
    stdout: _Output = CAPTURE,
    stderr: _Errors = CAPTURE,
) -> Effect[Exited, OSError]: ...


@overload
def executed[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    group: bool = False,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: _Input = None,
    stdout: _Output = CAPTURE,
    stderr: _Errors = CAPTURE,
) -> Effect[Exited, OSError, Environment]: ...


def executed[S: str](
    argv: Argv[S],
    /,
    *,
    stdin: _Input = None,
    stdout: _Output = CAPTURE,
    stderr: _Errors = CAPTURE,
    **options: Unpack[_Options],
) -> Effect[Exited, OSError, Environment]:
    planned = _planned(argv, **options)
    return planned >> partial(
        _executed, stdin=stdin, stdout=stdout, stderr=stderr
    )


def _status(exited: Exited) -> int:
    return exited.status


@overload
def command_status[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    group: bool = False,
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
    group: bool = False,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[int, OSError, Environment]: ...


def command_status[S: str](
    argv: Argv[S],
    /,
    *,
    stdin: bytes | str | None = None,
    **options: Unpack[_Options],
) -> Effect[int, OSError, Environment]:
    planned = _planned(argv, **options)
    inherited = partial(_executed, stdin=stdin, stdout=INHERIT, stderr=INHERIT)
    return planned >> inherited >> _status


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
    group: bool = False,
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
    group: bool = False,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
    stdin: bytes | str | None = None,
) -> Effect[Finished, CommandFailed | OSError, Environment]: ...


def command[S: str](
    argv: Argv[S],
    /,
    *,
    stdin: bytes | str | None = None,
    **options: Unpack[_Options],
) -> Effect[Finished, CommandFailed | OSError, Environment]:
    planned = _planned(argv, **options)
    return planned >> partial(_executed, stdin=stdin) >> _ok_on_zero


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
    resources = AsyncExitStack()
    try:
        child = await resources.enter_async_context(
            _running(invocation, stdout=PIPE, stderr=errors)
        )
    except OSError as error:
        yield Err(error)
        return
    try:
        output = cast("IO[bytes]", child.stdout)
        overlong = LineTooLong(limit=_line_limit)
        async for line in framed(
            _child_process.chunks(output), _line_limit, overlong=overlong
        ):
            if isinstance(line, Err):
                await resources.aclose()
                yield line
                return
            yield line
        status = await _child_process.waited(child)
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
    group: bool = False,
    env: Mapping[str, str],
    env_add: None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError]: ...


@overload
def command_lines[S: str](
    argv: Argv[S],
    /,
    *,
    cwd: Path | None = None,
    group: bool = False,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
) -> Stream[str, CommandFailed | LineTooLong | OSError, Environment]: ...


def command_lines[S: str](
    argv: Argv[S],
    /,
    **options: Unpack[_Options],
) -> Stream[str, CommandFailed | LineTooLong | OSError, Environment]:
    planned = _planned(argv, **options)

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
    child: Popen[bytes], *, requested: _Invocation
) -> CommandFailed | None:
    status = await _child_process.waited(child)
    if status != 0:
        return CommandFailed(argv=requested.argv, status=status, stderr="")
    return None


@final
class _LoggedChild(Service[Popen[bytes]]): ...


@overload
def command_logged[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    cwd: Path | None = None,
    group: bool = False,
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
    group: bool = False,
    env: None = None,
    env_add: Mapping[str, str] | None = None,
) -> Effect[None, CommandFailed | OSError, Environment]: ...


def command_logged[S: str](
    argv: Argv[S],
    /,
    *,
    log: Path,
    **options: Unpack[_Options],
) -> Effect[None, CommandFailed | OSError, Environment]:
    planned = _planned(argv, **options)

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
    def launch(output: IO[bytes]) -> Effect[Popen[bytes], OSError, Scope]:
        return entered(
            partial(_running, invocation, stdout=output, stderr=output),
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
