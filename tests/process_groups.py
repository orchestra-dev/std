from collections.abc import Sequence
from contextlib import suppress
from ctypes import CDLL
from fcntl import LOCK_EX, flock
from os import WNOHANG, wait, waitpid, waitstatus_to_exitcode
from pathlib import Path
from signal import SIGKILL
from sys import argv, executable
from typing import Final, Literal

from std.capabilities import retry
from std.collections import FrozenList
from std.command import (
    MERGED,
    Argv,
    Stops,
    ToFile,
    checked,
    command_lines,
    executed,
    shown,
    status_of,
)
from std.consumers import taken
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
    work: Effect[object, object, Environment],
    *,
    folder: Path,
) -> Steps[None, OSError, Environment | Scope]:
    running = yield from work.forked()
    ready = folder / "ready" >> read(bytes)
    yield from WAIT_FOR_READY(ready)
    yield from running.interrupted()


def check_log(
    args: Sequence[str],
    *,
    folder: Path,
    mode: Literal["append", "truncate"],
) -> None:
    log = folder / "log"
    _ = log.write_bytes(b"prior\n")
    output = ToFile(path=log, mode=mode)
    routed = Argv.of(*args) >> executed(
        cwd=folder, stops=Stops.GROUP, stdout=output, stderr=MERGED
    )
    work = routed >> checked if mode == "append" else routed
    assert (interrupted(work, folder=folder) > run) == Ok(None)
    prefix = b"prior\n" if mode == "append" else b""
    assert log.read_bytes() == prefix + b"diagnostic\nready\n"


def exercised(folder: Path, *, mode: str) -> None:
    args = (executable, "-c", PROGRAM, mode)
    match mode:
        case "lines":
            lines = command_lines(args, cwd=folder, stops=Stops.GROUP)
            assert (lines ^ taken(1) ^ FrozenList > run) == Ok(("ready",))
        case "logged":
            check_log(args, folder=folder, mode="append")
        case "redirected":
            check_log(args, folder=folder, mode="truncate")
        case "status":
            status = (
                Argv.of(*args)
                >> shown(cwd=folder, stops=Stops.GROUP, env={})
                >> status_of
            )
            assert (interrupted(status, folder=folder) > run) == Ok(None)
        case "direct":
            direct = Argv.of(*args) >> executed(cwd=folder) >> checked
            assert (interrupted(direct, folder=folder) > run) == Ok(None)
        case _:
            captured = Argv.of(*args) >> executed(cwd=folder, stops=Stops.GROUP)
            assert (captured.limited(seconds=1) > run) == Err(
                TimedOut(seconds=1)
            )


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
