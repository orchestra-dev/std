from ctypes import CDLL
from fcntl import LOCK_EX, flock
from os import umask, wait, waitstatus_to_exitcode
from pathlib import Path
from sys import argv, executable
from typing import Final, assert_type

from std.command import Argv, CommandFailed, detached
from std.effect import Effect, Environment
from std.result import raised
from std.runtime import run

SET_CHILD_SUBREAPER: Final = 36
WORKER: Final = """
from fcntl import LOCK_EX, flock
from os import environ, getpgrp, getpid
from pathlib import Path
from sys import argv, stderr, stdin

assert stdin.buffer.read() == b""
assert getpid() == getpgrp()
_, locale, *values = argv
assert environ.get("LC_ALL") == locale
with Path("gate").open() as gate:
    flock(gate, LOCK_EX)
    assert gate.read() == "returned"
print(repr(values), flush=True)
print("diagnostic", file=stderr)
raise SystemExit(19)
"""


def launched(folder: Path, *, mode: str) -> None:
    log = folder / "log"
    match mode:
        case "inherit":
            script = "import os; print(os.getenv('PARENT'), os.getenv('PROFILE'), 'PATH' in os.environ)"
            inherited = Argv(executable, "-c", script) >> detached(
                log=log, env_add={"PROFILE": "ci"}
            )
            _ = assert_type(
                inherited, Effect[None, OSError | CommandFailed, Environment]
            )
            parent = {"PARENT": "run", "PROFILE": "dev"}
            raised(inherited > run(environment=parent, core_limit=1))
            return
        case "empty":
            work = Argv("/usr/bin/env") >> detached(log=log, env={})
        case _:
            environment = {"LC_ALL": mode}
            arguments = [executable, "-c", WORKER, mode, "two words", "", "*"]
            work = Argv(*arguments) >> detached(
                log=log, env=environment, cwd=folder
            )
            arguments.clear()
    _ = assert_type(work, Effect[None, OSError | CommandFailed, Environment])
    raised(work > run(core_limit=1))


def observed(folder: Path, *, mode: str) -> int:
    with (folder / "gate").open("w") as gate:
        flock(gate, LOCK_EX)
        launched(folder, mode=mode)
        _ = gate.write("returned")
    _, status = wait()
    return waitstatus_to_exitcode(status)


if __name__ == "__main__":
    _, root, action = argv
    if CDLL(None).prctl(SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        raise SystemExit(2)
    _ = umask(0o002)
    status = observed(Path(root), mode=action)
    raise SystemExit(status)
