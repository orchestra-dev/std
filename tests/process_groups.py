from contextlib import suppress
from ctypes import CDLL
from fcntl import LOCK_EX, flock
from os import WNOHANG, wait, waitpid, waitstatus_to_exitcode
from pathlib import Path
from signal import SIGKILL
from sys import argv, executable
from typing import Final

from std.capabilities import retry
from std.command import (
    MERGED,
    ToFile,
    command,
    command_lines,
    command_logged,
    command_status,
    executed,
)
from std.consumers import collect
from std.effect import Effect, Environment, Scope, Steps, TimedOut, do
from std.files import read
from std.result import Err, Ok
from std.runtime import run
from std.schedule import Spaced

SET_CHILD_SUBREAPER: Final = 36
WAIT_FOR_READY: Final = retry(on=FileNotFoundError)[Spaced(seconds=0.01)]
PROGRAM: Final = """
from fcntl import LOCK_EX, flock
from os import fork, getpid, getpgrp, readlink, setsid
from pathlib import Path
from signal import alarm, pause
from sys import argv, stderr

mode = argv[1]
assert (getpid() == getpgrp()) == (mode != "direct")
Path("leader").write_text(str(getpid()))
if fork():
    if mode != "exited":
        alarm(8)
        pause()
    raise SystemExit(0)
alarm(6)
if mode == "escape":
    setsid()
Path("output").write_text(readlink("/proc/self/fd/1"))
print("diagnostic", file=stderr, flush=True)
print("ready", flush=True)
Path("ready").touch()
with Path("gate").open() as gate:
    flock(gate, LOCK_EX)
    assert gate.read() == "returned"
"""


@do
def interrupted(
    work: Effect[object, object, Environment], *, folder: Path
) -> Steps[None, OSError, Environment | Scope]:
    running = yield from work.forked()
    ready = folder / "ready" >> read(bytes)
    yield from WAIT_FOR_READY(ready)
    yield from running.interrupted()


def exercised(folder: Path, *, mode: str) -> None:
    args = (executable, "-c", PROGRAM, mode)
    match mode:
        case "lines":
            lines = command_lines(args, cwd=folder, group=True).taken(1)
            assert run(lines ^ collect()) == Ok(("ready",))
        case "logged" | "redirected":
            log = folder / "log"
            logged = (
                command_logged(args, log=log, cwd=folder, group=True)
                if mode == "logged"
                else executed(
                    args,
                    cwd=folder,
                    group=True,
                    stdout=ToFile(path=log),
                    stderr=MERGED,
                )
            )
            assert run(interrupted(logged, folder=folder)) == Ok(None)
            assert log.read_bytes() == b"diagnostic\nready\n"
        case "status":
            status = command_status(args, cwd=folder, group=True, env={})
            assert run(interrupted(status, folder=folder)) == Ok(None)
        case "direct":
            direct = command(args, cwd=folder)
            assert run(interrupted(direct, folder=folder)) == Ok(None)
        case _:
            captured = executed(args, cwd=folder, group=True)
            assert run(captured.limited(seconds=1)) == Err(TimedOut(seconds=1))


def observed(folder: Path, *, mode: str) -> int:
    with (folder / "gate").open("w") as gate:
        flock(gate, LOCK_EX)
        exercised(folder, mode=mode)
        leader = int((folder / "leader").read_text())
        assert not Path(f"/proc/{leader}").exists()
        if mode in {"escape", "direct"}:
            assert waitpid(-1, WNOHANG) == (0, 0)
            output = (folder / "output").read_text()
            for fd in Path("/proc/self/fd").iterdir():
                with suppress(FileNotFoundError):
                    assert str(fd.readlink()) != output
        _ = gate.write("returned")
    _, status = wait()
    return waitstatus_to_exitcode(status)


if __name__ == "__main__":
    _, root, action = argv
    if CDLL(None).prctl(SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        raise SystemExit(2)
    expected = 0 if action in {"escape", "direct"} else -SIGKILL
    assert observed(Path(root), mode=action) == expected
