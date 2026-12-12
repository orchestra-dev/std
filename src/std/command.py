from asyncio import create_subprocess_exec
from asyncio.subprocess import DEVNULL, PIPE
from typing import final
lazy from collections.abc import Mapping, Sequence
lazy from pathlib import Path

from std.collections import FrozenList
from std.effect import effect
from std.record import record
from std.result import Err, Ok, Result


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


def _text(output: bytes) -> str:
    return output.decode(errors="replace")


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
        if process.returncode is None:
            process.kill()
            _ = await process.wait()
    ran = FrozenList(argv)
    if status != 0:
        return Err(CommandFailed(argv=ran, status=status, stderr=_text(stderr)))
    return Ok(Finished(argv=ran, stdout=_text(stdout), stderr=_text(stderr)))
