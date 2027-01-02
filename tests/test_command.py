import asyncio
from collections.abc import AsyncGenerator, Iterator, Sequence
from contextlib import suppress
from itertools import accumulate, pairwise
from os import kill
from pathlib import Path
from sys import executable, platform
from typing import Final, LiteralString, assert_type

import pytest
from anyio.lowlevel import checkpoint
from hypothesis import given, strategies

from std._line_framing import framed
from std.collections import FrozenList, FrozenOrderedDict
from std.command import (
    CAPTURE,
    DISCARD,
    INHERIT,
    MERGED,
    PARENT_STDERR,
    Argv,
    CommandFailed,
    Exited,
    Finished,
    LineTooLong,
    Stops,
    ToFile,
    checked,
    command,
    command_lines,
    command_status,
    executed,
    shown,
    status_of,
)
from std.consumers import taken
from std.effect import Effect, Environment, TimedOut
from std.result import Err, Ok, Result, raised
from std.runtime import run
from std.stream import Pipeline, Stream
lazy from std.collections import OrderedSequence

HELPERS: Final = FrozenOrderedDict((
    "PYTHONPATH",
    str(Path(__file__).parent.parent),
))
PROFILE: Final = (
    executable,
    "-c",
    (
        "import os; print(os.getenv('PROFILE'), os.getenv('PARENT'), "
        "'PATH' in os.environ)"
    ),
)
INTERLEAVED: Final = (
    executable,
    "-c",
    (
        "import os\nos.write(1, b'a')\nos.write(2, bytes([255]))\n"
        "os.write(1, b'b')\nraise SystemExit(7)"
    ),
)


def test_one_vector_describes_one_lazy_command(tmp_path: Path) -> None:
    marker = tmp_path / "started"
    script = (
        "import sys\n"
        "with open(sys.argv[1], 'ab') as marker: marker.write(b'x')\n"
        "sys.stdout.buffer.write(b'\\x00'.join(arg.encode() for arg in sys.argv[2:]))\n"
        "sys.stderr.buffer.write(b'\\xff')\n"
        "sys.exit(7)"
    )
    argv = [executable, "-c", script, str(marker), "two words", "", "last"]
    expected = Exited(
        argv=FrozenList.of(argv),
        status=7,
        stdout=b"two words\x00\x00last",
        stderr=b"\xff",
    )
    plan = Argv.of(*argv) >> executed
    _ = assert_type(plan, Effect[Exited, OSError, Environment])
    argv.clear()
    assert not marker.exists()
    assert (plan > run) == Ok(expected)
    assert marker.read_bytes() == b"x"
    assert ((Argv.of(*expected.argv) >> executed) > run) == Ok(expected)
    assert marker.read_bytes() == b"xx"


def test_a_stream_supplies_one_complete_command_per_item() -> None:
    first = (executable, "-c", "print('first')")
    second = (executable, "-c", "print('second')")
    commands = FrozenList(Argv.of(*first), Argv.of(*second))
    plan = commands >> executed ^ FrozenList
    _ = assert_type(plan, Effect[FrozenList[Exited], OSError, Environment])
    assert (plan > run) == Ok(
        FrozenList(
            Exited(
                argv=FrozenList.of(first),
                status=0,
                stdout=b"first\n",
                stderr=b"",
            ),
            Exited(
                argv=FrozenList.of(second),
                status=0,
                stdout=b"second\n",
                stderr=b"",
            ),
        )
    )


def test_empty_command_has_no_program(tmp_path: Path) -> None:
    log = tmp_path / "log"
    with pytest.raises(TypeError, match="nonempty argument vector"):
        _ = Argv.of() >> executed(stdout=ToFile(path=log), stderr=MERGED)
    assert not log.exists()


def test_a_command_uses_its_declared_environment() -> None:
    environment = {"PROFILE": "review"}
    configured = Argv.of(*PROFILE) >> executed(env=environment)
    _ = assert_type(configured, Effect[Exited, OSError, Environment])
    for plan, expected in (
        (configured, b"review None False\n"),
        ((Argv.of(*PROFILE) >> executed(env={})), b"None None False\n"),
    ):
        found = plan > run(environment={"PARENT": "hidden"})
        assert isinstance(found, Ok)
        assert found.value.stdout == expected


def test_reusing_a_command_reads_the_environment_of_each_run() -> None:
    work = Argv.of(*PROFILE) >> executed
    for parent in ("one", "two"):
        result = work > run(environment={"PARENT": parent})
        assert isinstance(result, Ok)
        assert result.value.stdout == f"None {parent} False\n".encode()
    empty = work > run(environment={})
    assert isinstance(empty, Ok)
    assert empty.value.stdout == b"None None False\n"


def test_overrides_are_applied_to_the_nearest_environment() -> None:
    changes = {"PROFILE": "ci"}
    work = Argv.of(*PROFILE) >> executed(env_add=changes) >> checked
    _ = assert_type(
        work, Effect[Finished, OSError | CommandFailed, Environment]
    )
    parent = {"PROFILE": "dev", "PARENT": "inner"}
    local = Environment.provides(parent).provide(work)
    result = local > run(environment={"PARENT": "outer", "PATH": "/outer"})
    assert isinstance(result, Ok)
    assert result.value.stdout == "ci inner False\n"
    assert parent == {"PROFILE": "dev", "PARENT": "inner"}


def test_an_explicit_environment_needs_no_runtime_service() -> None:
    async def host() -> Result[Exited, OSError]:
        return await (Argv.of(*PROFILE) >> executed(env={}))

    result = asyncio.run(host())
    assert isinstance(result, Ok)
    assert result.value.stdout == b"None None False\n"


def test_streams_and_logs_merge_the_same_overrides(tmp_path: Path) -> None:
    parent = {"PARENT": "run", "PROFILE": "dev"}
    changes = {"PROFILE": ""}
    lines = command_lines(PROFILE, env_add=changes)
    _ = assert_type(
        lines, Stream[str, CommandFailed | LineTooLong | OSError, Environment]
    )
    log = tmp_path / "out"
    logged = (
        Argv.of(*PROFILE)
        >> executed(stdout=ToFile(path=log), env_add={"PROFILE": ""})
    ) >> checked
    _ = assert_type(
        logged, Effect[Finished, CommandFailed | OSError, Environment]
    )
    changes.clear()
    assert (lines ^ FrozenList > run(environment=parent)) == Ok(
        FrozenList(" run False")
    )
    assert (logged > run(environment=parent)) == Ok(
        Finished(argv=FrozenList.of(PROFILE), stdout="", stderr="")
    )
    assert log.read_text() == " run False\n"


def test_empty_additions_preserve_the_runtime_environment(
    capfd: pytest.CaptureFixture[str],
) -> None:
    work = Argv.of(*PROFILE) >> shown(env_add={}) >> status_of
    _ = assert_type(work, Effect[int, OSError, Environment])
    assert (work > run(environment={"PARENT": "run"})) == Ok(0)
    assert capfd.readouterr().out == "None run False\n"


@pytest.mark.parametrize("status", [0, 3])
def test_executed_captures_raw_streams_at_any_status(status: int) -> None:
    script = (
        "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read()); "
        f"sys.stderr.buffer.write(bytes([254])); sys.exit({status})"
    )
    argv = [executable, "-c", script]
    assert (Argv.of(*argv) >> executed(stdin=b"\x00\xff") > run) == Ok(
        Exited(
            argv=FrozenList.of(argv),
            status=status,
            stdout=b"\x00\xff",
            stderr=b"\xfe",
        )
    )


@pytest.mark.parametrize(
    ("stdin", "expected"), [(None, b""), ("é", b"\xc3\xa9")]
)
def test_executed_closes_stdin_after_input(
    stdin: str | None,
    expected: bytes,
) -> None:
    script = "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read())"
    argv = [executable, "-c", script]
    assert (Argv.of(*argv) >> executed(stdin=stdin) > run) == Ok(
        Exited(argv=FrozenList.of(argv), status=0, stdout=expected, stderr=b"")
    )


def test_inheritance_preserves_stdin_bytes_and_uses_the_parent_directory(
    tmp_path: Path,
) -> None:
    child = tmp_path / "child"
    child.mkdir()
    script = """
from pathlib import Path
from sys import executable
from std.command import INHERIT, MERGED, Argv, ToFile, executed
from std.result import raised
from std.runtime import run

echo = (executable, "-c", "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read())")
assert raised((Argv.of(*echo) >> executed) > run).stdout == b""
assert raised((Argv.of(*echo) >> executed(stdin="inherit")) > run).stdout == b"inherit"
copy = (Argv.of(*echo) >> executed(cwd=Path("child"), stdin=INHERIT, stdout=ToFile(path=Path("copy")), stderr=MERGED))
assert raised(copy > run).status == 0
"""
    data = b"\xff\x00\r\n"
    outer = Argv.of(executable, "-c", script) >> executed(
        cwd=tmp_path, stdin=data
    )
    done = raised(outer > run)
    assert done.status == 0, done.stderr
    assert (tmp_path / "copy").read_bytes() == data
    assert not (child / "copy").exists()


def test_merged_capture_keeps_the_order_of_child_writes() -> None:
    work = Argv.of(*INTERLEAVED) >> executed(stderr=MERGED)
    _ = assert_type(work, Effect[Exited, OSError, Environment])
    assert (work > run) == Ok(
        Exited(
            argv=FrozenList.of(INTERLEAVED),
            status=7,
            stdout=b"a\xffb",
            stderr=b"",
        )
    )


def test_a_command_can_keep_parent_stdout_free_for_a_protocol(
    capfdbinary: pytest.CaptureFixture[bytes],
) -> None:
    work = Argv.of(*INTERLEAVED) >> executed(
        stdout=PARENT_STDERR, stderr=INHERIT, env={}
    )
    _ = assert_type(work, Effect[Exited, OSError, Environment])
    done = raised(work > run)
    assert (done.status, done.stdout, done.stderr) == (7, b"", b"")
    assert capfdbinary.readouterr() == (b"", b"a\xffb")
    inherited = Argv.of(*INTERLEAVED) >> executed(stdout=INHERIT, stderr=MERGED)
    assert raised(inherited > run) == done
    assert capfdbinary.readouterr() == (b"a\xffb", b"")


def test_each_stream_can_be_captured_or_discarded_independently() -> None:
    output = Argv.of(*INTERLEAVED) >> executed(stdout=CAPTURE, stderr=DISCARD)
    errors = Argv.of(*INTERLEAVED) >> executed(stdout=DISCARD, stderr=CAPTURE)
    first, second = raised((output & errors) > run)
    assert (first.stdout, first.stderr) == (b"ab", b"")
    assert (second.stdout, second.stderr) == (b"", b"\xff")


def test_each_file_route_opens_at_execution_with_its_own_mode(
    tmp_path: Path,
) -> None:
    output, errors = tmp_path / "report", tmp_path / "diagnostics"
    work = Argv.of(*INTERLEAVED) >> executed(
        stdout=ToFile(path=output), stderr=ToFile(path=errors, mode="append")
    )
    assert not output.exists()
    assert not errors.exists()
    _ = output.write_bytes(b"previous")
    _ = errors.write_bytes(b"before")
    for _ in range(2):
        done = raised(work > run)
        assert (done.status, done.stdout, done.stderr) == (7, b"", b"")
    assert output.read_bytes() == b"ab"
    assert errors.read_bytes() == b"before\xff\xff"
    combined = Argv.of(*INTERLEAVED) >> executed(
        stdout=ToFile(path=output, mode="append"), stderr=MERGED
    )
    assert (combined > run) == Ok(
        Exited(
            argv=FrozenList.of(INTERLEAVED), status=7, stdout=b"", stderr=b""
        )
    )
    assert output.read_bytes() == b"aba\xffb"


def test_one_file_for_both_streams_requires_merged(tmp_path: Path) -> None:
    log = tmp_path / "log"
    alias = tmp_path / "alias"
    other = tmp_path / "other"
    shared = ToFile(path=log)
    work = Argv.of(*INTERLEAVED) >> executed(stdout=shared, stderr=shared)
    with pytest.raises(ValueError, match="MERGED"):
        _ = work > run
    assert not log.exists()
    _ = log.write_bytes(b"prior")
    alias.symlink_to(log)
    other.hardlink_to(log)
    for path in (alias, other):
        with pytest.raises(ValueError, match="MERGED"):
            _ = (
                Argv.of(*INTERLEAVED)
                >> executed(stdout=shared, stderr=ToFile(path=path))
            ) > run
    assert log.read_bytes() == b"prior"


def test_file_routes_open_before_launch(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    blocked = Argv.of(*INTERLEAVED) >> executed(
        stderr=ToFile(path=missing / "log")
    )
    assert (blocked > run).failing_as(type) == Err(FileNotFoundError)
    log = tmp_path / "log"
    _ = log.write_bytes(b"prior")
    refused = Argv.of(str(missing)) >> executed(stdout=ToFile(path=log))
    assert (refused > run).failing_as(type) == Err(FileNotFoundError)
    assert log.read_bytes() == b""


@pytest.mark.parametrize(
    ("payload", "expected"),
    [(None, b""), ("é", b"\xc3\xa9"), (b"\xff", b"\xff")],
)
def test_command_status_inherits_both_outputs_and_returns_the_exit_code(
    payload: bytes | str | None,
    expected: bytes,
    capfdbinary: pytest.CaptureFixture[bytes],
    tmp_path: Path,
) -> None:
    script = (
        "import os, sys; sys.stdout.buffer.write(sys.stdin.buffer.read()); "
        "sys.stderr.write(os.getcwd()); sys.exit(int(os.environ['STATUS']))"
    )
    argv = [executable, "-c", script]
    assert (
        Argv.of(*argv)
        >> shown(stdin=payload, env={"STATUS": "9"}, cwd=tmp_path)
        >> status_of
        > run
    ) == Ok(9)
    assert capfdbinary.readouterr() == (expected, str(tmp_path).encode())


def test_a_command_status_spawn_error_keeps_its_type(tmp_path: Path) -> None:
    result = Argv.of(str(tmp_path / "missing")) >> command_status > run
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)


def test_a_command_that_exits_zero_gives_its_output() -> None:
    argv = [executable, "-c", "print('hi')"]
    finished = Finished(argv=FrozenList.of(argv), stdout="hi\n", stderr="")
    _ = assert_type(checked, Pipeline[Exited, Finished, CommandFailed])
    assert (
        ((Argv.of(*argv) >> executed) >> checked > run)
        == ((Argv.of(*argv) >> command) > run)
        == Ok(finished)
    )


@pytest.mark.parametrize(
    ("stdin", "expected"), [("é", "c3a9\n"), (b"\x00\xff", "00ff\n")]
)
def test_a_command_reads_the_given_stdin(
    stdin: bytes | str,
    expected: str,
) -> None:
    argv = [
        executable,
        "-c",
        "import sys\nprint(sys.stdin.buffer.read().hex())",
    ]
    finished = Finished(argv=FrozenList.of(argv), stdout=expected, stderr="")
    assert ((Argv.of(*argv) >> executed(stdin=stdin) >> checked) > run) == Ok(
        finished
    )


def test_a_command_that_exits_non_zero_fails_with_its_status() -> None:
    parts: tuple[LiteralString, ...] = (
        "sh",
        "-c",
        "echo out; echo no >&2; exit 3",
    )
    argv = list(parts)
    failed = CommandFailed(
        argv=FrozenList.of(argv), status=3, stdout="out\n", stderr="no\n"
    )
    assert (
        ((Argv.of(*argv) >> executed) >> checked > run)
        == ((Argv.of(*argv) >> command) > run)
        == Err(failed)
    )


def test_checked_decodes_only_captured_bytes_with_replacement() -> None:
    work = (Argv.of(*INTERLEAVED) >> executed(env={}, stderr=MERGED)) >> checked
    _ = assert_type(
        work, Effect[Finished, CommandFailed | OSError, Environment]
    )
    assert (work > run) == Err(
        CommandFailed(
            argv=FrozenList.of(INTERLEAVED),
            status=7,
            stdout="a\ufffdb",
            stderr="",
        )
    )


def test_a_failed_command_skips_the_next_and_keeps_its_output(
    tmp_path: Path,
) -> None:
    trace = tmp_path / "trace"
    script = (
        "import sys\n"
        "with open(sys.argv[1], 'a') as log: print(sys.argv[2], file=log)\n"
        "print('partial output')\n"
        "print(sys.argv[2], 'refused', file=sys.stderr)\n"
        "sys.exit(int(sys.argv[3]))"
    )
    child = (executable, "-c", script, str(trace))
    first = (*child, "first", "23")

    def follow_up(_: Finished) -> Argv:
        return Argv.of(*child, "second", "41")

    work = (Argv.of(*first) >> command) >> follow_up >> command
    assert not trace.exists()
    result = work > run
    assert trace.read_text() == "first\n"
    assert result == Err(
        CommandFailed(
            argv=FrozenList.of(first),
            status=23,
            stdout="partial output\n",
            stderr="first refused\n",
        )
    )


def test_a_missing_program_is_not_found() -> None:
    match Argv.of("std-no-such-program") >> command > run:
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


@pytest.mark.parametrize("output", ["captured", "logged"])
def test_a_limited_command_ends_its_child(
    tmp_path: Path,
    *,
    output: str,
) -> None:
    pid_file = tmp_path / "pid"
    script = (
        "import os, pathlib, time; "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
        "time.sleep(60)"
    )
    argv = [executable, "-c", script]
    log = ToFile(path=tmp_path / "log", mode="append")
    work = (
        (Argv.of(*argv) >> executed(stdout=log, stderr=MERGED)) >> checked
        if output == "logged"
        else (Argv.of(*argv) >> command)
    )
    assert (work.limited(seconds=1) > run) == Err(TimedOut(seconds=1))
    pid = int(pid_file.read_text())
    with pytest.raises(ProcessLookupError):
        kill(pid, 0)


def test_command_lines_gives_the_lines_in_order() -> None:
    argv = [executable, "-c", "print('one'); print('two'); print('three')"]
    assert (command_lines(argv) ^ FrozenList > run) == Ok(
        FrozenList("one", "two", "three")
    )


def test_command_lines_taken_ends_a_child_that_prints_forever() -> None:
    script = (
        "import os, time\n"
        "while True:\n"
        "    print(os.getpid(), flush=True)\n"
        "    time.sleep(0.01)"
    )
    match (
        command_lines([executable, "-c", script]) ^ taken(1) ^ FrozenList > run
    ):
        case Ok(FrozenList([line])):
            pass
        case other:
            pytest.fail(f"expected one line, got {other!r}")
    with pytest.raises(ProcessLookupError):
        kill(int(line), 0)


def test_command_lines_ends_with_the_failure_of_a_non_zero_exit() -> None:
    argv = ["sh", "-c", "echo out; echo no >&2; exit 3"]
    failed = CommandFailed(argv=FrozenList.of(argv), status=3, stderr="no\n")
    assert (command_lines(argv).merged() ^ FrozenList > run) == Ok(
        FrozenList("out", failed)
    )


def test_command_lines_of_a_missing_program_is_not_found() -> None:
    match command_lines(["std-no-such-program"]) ^ FrozenList > run:
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


def test_command_lines_reads_a_line_longer_than_asyncio_default() -> None:
    argv = [executable, "-c", "print('x' * 100_000)"]
    assert (command_lines(argv) ^ FrozenList > run) == Ok(
        FrozenList("x" * 100_000)
    )


def test_command_lines_accepts_exactly_the_byte_limit() -> None:
    line = "é" * 524_288
    script = (
        "import sys; sys.stdout.buffer.write(b'\\xc3\\xa9' * 524_288 + b'\\n')"
    )
    argv = FrozenList(executable, "-c", script)
    assert (command_lines(argv) ^ FrozenList > run) == Ok(FrozenList(line))


def _whole_lines(data: bytes, limit: int) -> Iterator[Result[str, LineTooLong]]:
    payloads = data.split(b"\n")
    if not data or data.endswith(b"\n"):
        _ = payloads.pop()
    for payload in payloads:
        if len(payload) > limit:
            yield Err(LineTooLong(limit=limit))
            return
        yield Ok(payload.decode(errors="replace"))


SHORT_BYTES: Final = strategies.binary(max_size=12)
SIZES: Final = strategies.integers(0, 8)


@given(
    parts=strategies.lists(SHORT_BYTES, max_size=10),
    sizes=strategies.lists(SIZES, max_size=18),
    limit=strategies.integers(0, 16),
)
def test_command_line_framing_is_independent_of_chunk_boundaries(
    parts: Sequence[bytes],
    sizes: Sequence[int],
    *,
    limit: int,
) -> None:
    data = b"\n".join(parts)
    cuts = FrozenList(0, *accumulate(sizes))

    async def chunks() -> AsyncGenerator[bytes]:
        await checkpoint()
        for start, end in pairwise(cuts):
            yield data[start:end]
        yield data[sum(sizes) :]

    async def read() -> OrderedSequence[Result[str, LineTooLong]]:
        return FrozenList.of([
            line
            async for line in framed(
                chunks(), limit, overlong=LineTooLong(limit=limit)
            )
        ])

    assert asyncio.run(read()) == FrozenList.of(_whole_lines(data, limit))


@pytest.mark.skipif(platform != "linux", reason="checks Linux pipe descriptors")
def test_command_lines_releases_a_child_after_oversized_output(
    tmp_path: Path,
) -> None:
    pid_file = tmp_path / "pid"
    script = (
        "import os, pathlib, sys, time; "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
        "print(os.readlink('/proc/self/fd/1'), flush=True); "
        "sys.stdout.write('x' * 1_048_577); sys.stdout.flush(); "
        "time.sleep(60)"
    )
    lines = (
        command_lines(FrozenList(executable, "-c", script)).merged()
        ^ FrozenList
    )
    match lines.limited(seconds=5) > run:
        case Ok(FrozenList([str() as pipe, failure])):
            assert failure == LineTooLong(limit=1_048_576)
        case other:
            pytest.fail(
                f"expected the pipe name and line failure, got {other!r}"
            )
    pid = int(pid_file.read_text())
    with pytest.raises(ProcessLookupError):
        kill(pid, 0)
    for fd in Path("/proc/self/fd").iterdir():
        with suppress(FileNotFoundError):
            assert str(fd.readlink()) != pipe


def test_checked_appends_both_streams_directly_to_the_log(
    tmp_path: Path,
) -> None:
    log = tmp_path / "log"
    script = (
        "import os, stat\n"
        "assert stat.S_ISREG(os.fstat(1).st_mode)\n"
        "assert os.path.sameopenfile(1, 2)\n"
        "os.write(1, b'out')\n"
        "os.write(2, b'err')"
    )
    argv = (executable, "-c", script)
    output = ToFile(path=log, mode="append")
    work = (Argv.of(*argv) >> executed(stdout=output, stderr=MERGED)) >> checked
    assert not log.exists()
    _ = log.write_bytes(b"before")
    for _ in range(2):
        assert (work > run) == Ok(
            Finished(argv=FrozenList.of(argv), stdout="", stderr="")
        )
    assert log.read_bytes() == b"before" + b"outerr" * 2


def test_checked_keeps_the_status_and_leaves_raw_bytes_in_the_log(
    tmp_path: Path,
) -> None:
    log = tmp_path / "log"
    output = ToFile(path=log, mode="append")
    work = (
        Argv.of(*INTERLEAVED) >> executed(stdout=output, stderr=MERGED)
    ) >> checked
    failed = CommandFailed(argv=FrozenList.of(INTERLEAVED), status=7, stderr="")
    assert (work > run) == Err(failed)
    assert log.read_bytes() == b"a\xffb"


def test_checked_preserves_file_and_launch_failures(
    tmp_path: Path,
) -> None:
    missing = tmp_path / "missing"
    output = ToFile(path=missing / "log", mode="append")
    blocked = (
        Argv.of(*INTERLEAVED) >> executed(stdout=output, stderr=MERGED)
    ) >> checked
    assert (blocked > run).failing_as(type) == Err(FileNotFoundError)
    log = tmp_path / "log"
    _ = log.write_bytes(b"prior")
    append = ToFile(path=log, mode="append")
    refused = (
        Argv.of(str(missing)) >> executed(stdout=append, stderr=MERGED)
    ) >> checked
    assert (refused > run).failing_as(type) == Err(FileNotFoundError)
    assert log.read_bytes() == b"prior"


@pytest.mark.skipif(platform != "linux", reason="adopts grandchildren on Linux")
@pytest.mark.parametrize(
    "mode",
    [
        "captured",
        "exited",
        "escape",
        "direct",
        "lines",
        "logged",
        "redirected",
        "status",
    ],
)
def test_cancellation_respects_the_owned_process_group(
    tmp_path: Path,
    mode: str,
) -> None:
    args = (executable, "-m", "tests.process_groups", str(tmp_path), mode)
    worker = Argv.of(*args) >> executed(env_add=HELPERS)
    observed = worker.limited(seconds=15) > run(core_limit=1)
    assert isinstance(observed, Ok)
    assert observed.value.status == 0, observed.value.stderr


def test_a_grouped_command_handles_full_pipes_in_both_directions() -> None:
    script = (
        "import sys\n"
        "sys.stderr.buffer.write(b'x' * 1048576)\n"
        "sys.stdout.buffer.write(sys.stdin.buffer.read())\n"
        "raise SystemExit(17)"
    )
    args = (executable, "-c", script)
    data = b"\xff" * 1048576
    work = Argv.of(*args) >> executed(stdin=data, env={}, stops=Stops.GROUP)
    _ = assert_type(work, Effect[Exited, OSError, Environment])
    assert (work.limited(seconds=10) > run) == Ok(
        Exited(
            argv=FrozenList.of(args),
            status=17,
            stdout=data,
            stderr=b"x" * 1048576,
        )
    )


def test_grouped_commands_preserve_launch_errors(tmp_path: Path) -> None:
    missing = (
        Argv.of(str(tmp_path / "missing"))
        >> executed(stops=Stops.GROUP)
        >> checked
    )
    assert (missing > run).failing_as(type) == Err(FileNotFoundError)
