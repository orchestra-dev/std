from os import kill
from pathlib import Path
from sys import executable

import pytest

from std.collections import FrozenList
from std.command import CommandFailed, Finished, command
from std.effect import TimedOut
from std.result import Err, Ok
from std.runtime import run


def test_a_command_that_exits_zero_gives_its_output() -> None:
    argv = [executable, "-c", "print('hi')"]
    finished = Finished(argv=FrozenList(argv), stdout="hi\n", stderr="")
    assert run(command(argv)) == Ok(finished)


def test_a_command_reads_the_given_stdin() -> None:
    argv = [executable, "-c", "print(input().upper())"]
    match run(command(argv, stdin="quiet\n")):
        case Ok(Finished(stdout=stdout)):
            assert stdout == "QUIET\n"
        case other:
            pytest.fail(f"expected the output, got {other!r}")


def test_a_command_that_exits_non_zero_fails_with_its_status() -> None:
    argv = ["sh", "-c", "echo no >&2; exit 3"]
    failed = CommandFailed(argv=FrozenList(argv), status=3, stderr="no\n")
    assert run(command(argv)) == Err(failed)


def test_a_missing_program_is_not_found() -> None:
    match run(command(["std-no-such-program"])):
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


def test_a_limited_command_ends_its_child(tmp_path: Path) -> None:
    pid_file = tmp_path / "pid"
    script = (
        "import os, pathlib, time; "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
        "time.sleep(60)"
    )
    limited = command([executable, "-c", script]).limited(seconds=1)
    assert run(limited) == Err(TimedOut(seconds=1))
    pid = int(pid_file.read_text())
    with pytest.raises(ProcessLookupError):
        kill(pid, 0)
