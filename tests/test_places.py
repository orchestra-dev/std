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


def program(
    name: str, /, *, given: bytes
) -> Effect[tuple[int, bytes, bytes], OSError, Environment]:
    def outcome(exited: Exited) -> tuple[int, bytes, bytes]:
        return exited.status, exited.stdout, exited.stderr

    args = (executable, "-m", "tests.standard_streams", name)
    return executed(args, stdin=given) >> outcome


def test_standard_input_flows_to_standard_output() -> None:
    _ = assert_type(shout, Effect[Sink, OSError | Malformed])
    assert (program("shout", given=b"hello\n") > run) == Ok((
        0,
        b"HELLO\n",
        b"",
    ))


def test_a_codec_converts_both_standard_streams() -> None:
    _ = assert_type(double, Effect[Sink, OSError | Malformed])
    assert (program("double", given=b"21") > run) == Ok((0, b"42", b""))


def test_malformed_standard_input_fails_before_any_output() -> None:
    assert (program("double", given=b"many") > run) == Ok((1, b"", b""))


def test_standard_error_is_its_own_place() -> None:
    assert (program("warn", given=b"careful") > run) == Ok((0, b"", b"careful"))


def test_a_write_to_a_sink_takes_no_mode() -> None:
    save = write(str, to=STDOUT)
    _ = assert_type(save, Pipeline[str, Sink, OSError | Malformed])


def test_a_source_and_a_sink_move_bytes_for_any_place(tmp_path: Path) -> None:
    sent: list[bytes] = []

    def take() -> Effect[bytes, OSError]:
        return settled(Ok(b'{"name":"lane"}'))

    def give(data: bytes) -> Effect[None, OSError]:
        sent.append(data)
        return settled(Ok(None))

    inbox = Source(name="inbox", take=take)
    outbox = Sink(name="outbox", give=give)
    relay = read(Json, at=inbox) >> write(Json, to=outbox)
    assert (relay > run) == Ok(outbox)
    assert sent == [b'{"name":"lane"}']
    rows = streamed(("a", "b")) >> write(str, to=outbox)
    _ = assert_type(rows, Stream[Sink, OSError | Malformed])
    assert (rows ^ collect() > run) == Ok(FrozenList((outbox, outbox)))
    assert sent[1:] == [b"a", b"b"]
    copy = read(bytes, at=inbox) >> write(bytes, to=tmp_path / "copy")
    assert (copy > run) == Ok(tmp_path / "copy")


def test_a_failing_place_keeps_its_failure() -> None:
    def refused() -> Effect[bytes, OSError]:
        return settled(Err(ConnectionResetError()))

    closed = Source(name="closed", take=refused)
    assert (read(str, at=closed) > run).failing_as(type) == Err(
        ConnectionResetError
    )
    text = read(str, at=Source(name="wire", take=lambda: settled(Ok(b"\xff"))))
    assert (text > run) == Err(
        Malformed(message="wire: Invalid UTF-8 at byte 0")
    )
