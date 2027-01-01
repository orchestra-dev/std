from asyncio import Queue
from pathlib import Path
from sys import executable
from typing import assert_type

from std.codec import Json
from std.collections import FrozenList
from std.command import Exited, executed
from std.consumers import collect
from std.effect import Effect, Environment, settled
from std.files import read, write
from std.places import STDOUT, Sink, Source
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, Stream, streamed
from tests.standard_streams import double, shout


def arguments(name: str, /) -> FrozenList[str]:
    return FrozenList((executable, "-m", "tests.standard_streams", name))


def program(
    name: str, /, *, given: bytes
) -> Effect[Exited, OSError, Environment]:
    return executed(arguments(name), stdin=given)


def exited(
    name: str, /, *, status: int = 0, stdout: bytes = b"", stderr: bytes = b""
) -> Ok[Exited]:
    return Ok(
        Exited(
            argv=arguments(name), status=status, stdout=stdout, stderr=stderr
        )
    )


def test_standard_input_flows_to_standard_output() -> None:
    _ = assert_type(shout, Effect[Sink, OSError | Malformed])
    assert (program("shout", given=b"hello\n") > run) == exited(
        "shout", stdout=b"HELLO\n"
    )


def test_a_codec_converts_both_standard_streams() -> None:
    _ = assert_type(double, Effect[Sink, OSError | Malformed])
    assert (program("double", given=b"21") > run) == exited(
        "double", stdout=b"42"
    )


def test_malformed_standard_input_fails_before_any_output() -> None:
    assert (program("double", given=b"many") > run) == exited(
        "double", status=1
    )


def test_standard_error_is_its_own_place() -> None:
    assert (program("warn", given=b"careful") > run) == exited(
        "warn", stderr=b"careful"
    )


def test_a_write_to_a_sink_takes_no_mode() -> None:
    save = write(str, to=STDOUT)
    _ = assert_type(save, Pipeline[str, Sink, OSError | Malformed])


def test_a_source_and_a_sink_move_bytes_for_any_place(tmp_path: Path) -> None:
    sent = Queue[bytes]()

    def take() -> Effect[bytes, OSError]:
        return settled(Ok(b'{"name":"lane"}'))

    def give(data: bytes) -> Effect[None, OSError]:
        sent.put_nowait(data)
        return settled(Ok(None))

    inbox = Source(name="inbox", take=take)
    outbox = Sink(name="outbox", give=give)
    relay = read(Json, at=inbox) >> write(Json, to=outbox)
    assert (relay > run) == Ok(outbox)
    assert sent.get_nowait() == b'{"name":"lane"}'
    rows = streamed(("a", "b")) >> write(str, to=outbox)
    _ = assert_type(rows, Stream[Sink, OSError | Malformed])
    assert (rows ^ collect() > run) == Ok(FrozenList((outbox, outbox)))
    assert (sent.get_nowait(), sent.get_nowait()) == (b"a", b"b")
    assert sent.empty()
    copy = read(bytes, at=inbox) >> write(bytes, to=tmp_path / "copy")
    assert (copy > run) == Ok(tmp_path / "copy")


def test_a_failing_place_keeps_its_failure() -> None:
    def refused() -> Effect[bytes, OSError]:
        return settled(Err(ConnectionResetError()))

    closed = Source(name="closed", take=refused)
    assert (read(str, at=closed) > run).failing_as(type) == Err(
        ConnectionResetError
    )

    def garbled() -> Effect[bytes, OSError]:
        return settled(Ok(b"\xff"))

    text = read(str, at=Source(name="wire", take=garbled))
    assert (text > run) == Err(
        Malformed(message="wire: Invalid UTF-8 at byte 0")
    )
