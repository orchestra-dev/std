from asyncio import Queue
from functools import partial
from pathlib import Path
from sys import executable
from typing import assert_type

from std.codec import Json, decode, encode
from std.collections import FrozenList
from std.command import Argv, Exited, executed
from std.effect import Effect, Environment, settled
from std.files import STDOUT, File, text
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Resource, Stream
from tests.launching import HELPERS
from tests.standard_streams import double, shout


def arguments(name: str, /) -> FrozenList[str]:
    return FrozenList(executable, "-m", "tests.standard_streams", name)


def program(
    name: str,
    /,
    *,
    given: bytes,
) -> Effect[Exited, OSError, Environment]:
    return Argv.of(*arguments(name)) >> executed(stdin=given, env_add=HELPERS)


def exited(
    name: str,
    /,
    *,
    status: int = 0,
    stdout: bytes = b"",
    stderr: bytes = b"",
) -> Ok[Exited]:
    return Ok(
        Exited(
            argv=arguments(name), status=status, stdout=stdout, stderr=stderr
        )
    )


def test_standard_input_flows_to_standard_output() -> None:
    _ = assert_type(shout, Effect[str, OSError | Malformed])
    assert (program("shout", given=b"hello\n") > run) == exited(
        "shout", stdout=b"HELLO\n"
    )


def test_a_codec_converts_both_standard_streams() -> None:
    _ = assert_type(double, Effect[str, OSError | Malformed])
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


def given(data: bytes, /, *, sent: Queue[bytes]) -> Effect[None, OSError]:
    sent.put_nowait(data)
    return settled(Ok(None))


def test_a_receiving_end_takes_what_any_source_gives(tmp_path: Path) -> None:
    sent = Queue[bytes]()
    outbox = Resource(receiver=partial(given, sent=sent))
    inbox = settled(Ok(b'{"name":"lane"}'))
    relay = inbox >> decode(Json) >> encode(Json) >> outbox
    _ = assert_type(relay, Effect[str, Malformed | OSError])
    assert (relay > run) == Ok('{"name":"lane"}')
    assert sent.get_nowait() == b'{"name":"lane"}'
    rows = FrozenList("a", "b") >> outbox
    _ = assert_type(rows, Stream[str, OSError | Malformed])
    assert (rows ^ FrozenList > run) == Ok(FrozenList("a", "b"))
    assert (sent.get_nowait(), sent.get_nowait()) == (b"a", b"b")
    assert sent.empty()
    copy = inbox >> File(tmp_path / "copy") >> outbox
    assert (copy > run) == Ok(b'{"name":"lane"}')
    assert sent.get_nowait() == b'{"name":"lane"}'


def test_a_failing_source_keeps_its_failure() -> None:
    failure = ConnectionResetError()
    closed: Effect[bytes, OSError] = settled(Err(failure))
    assert (closed >> text > run).failing_as(type) == Err(ConnectionResetError)
    assert (closed >> STDOUT > run).failing_as(type) == Err(
        ConnectionResetError
    )
    assert (b"\xff" >> text > run) == Err(
        Malformed(message="Invalid UTF-8 at byte 0")
    )
