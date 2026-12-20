from ctypes import CDLL
from fcntl import LOCK_EX, flock
from os import umask, wait, waitstatus_to_exitcode
from pathlib import Path
from sys import argv, executable
from typing import Final, assert_type

from std.command import CommandFailed, detached
from std.effect import Effect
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


def observed(folder: Path, *, mode: str) -> int:
    log = folder / "log"
    if mode == "empty":
        work = detached(("/usr/bin/env",), log=log, env={})
    else:
        environment = {"LC_ALL": mode}
        arguments = [executable, "-c", WORKER, mode, "two words", "", "*"]
        work = detached(arguments, log=log, env=environment, cwd=folder)
        arguments.clear()
        environment.clear()
    _ = assert_type(work, Effect[None, OSError | CommandFailed])
    with (folder / "gate").open("w") as gate:
        flock(gate, LOCK_EX)
        raised(run(work, core_limit=1))
        _ = gate.write("returned")
    _, status = wait()
    return waitstatus_to_exitcode(status)


if __name__ == "__main__":
    _, root, action = argv
    if CDLL(None).prctl(SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        raise SystemExit(2)
    _ = umask(0o002)
    raise SystemExit(observed(Path(root), mode=action))
