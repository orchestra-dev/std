from asyncio import Event, Queue, sleep
from errno import EADDRINUSE, EMSGSIZE
from functools import partial
from os import fstat
from pathlib import Path
from typing import assert_type

import pytest

from std.collections import FrozenList
from std.consumers import taken
from std.effect import Effect, Scope, Steps, TimedOut, do, effect, entered
from std.files import File, text
from std.network import (
    Connection,
    Listener,
    Packets,
    Parcel,
    Tcp,
    Unix,
    accepting,
    connected,
    listening,
    peer,
    serving,
)
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, PureStep, each, step
lazy from std.network import Address

type Failure = OSError | Malformed


@step
def echoed(data: bytes) -> bytes:
    return data


@step
def enlarged(_: bytes) -> bytes:
    return b"x" * 70_000


@step
def unencodable(_: bytes) -> str:
    return "\ud800"


@do
def exchanged(
    at: Address,
    request: bytes | str,
    *,
    by: PureStep[bytes, [], bytes],
) -> Steps[bytes, Failure, Scope]:
    listener = yield from at >> listening
    _ = yield from (listener >> serving(by)).forked()
    reply = yield from Ok(request) >> peer(listener.address)
    return reply


def test_the_steps_have_these_types() -> None:
    at = Unix(path=Path("socket"))
    _ = assert_type("x" >> peer(at), Effect[bytes, Failure])
    _ = assert_type(at >> connected, Effect[Connection, OSError, Scope])
    _ = assert_type(at >> listening, Effect[Listener, OSError, Scope])
    _ = assert_type(serving(echoed), Pipeline[Listener, None, OSError])


@pytest.mark.parametrize("size", [0, 1, 3_000_000])
def test_a_peer_gets_the_whole_reply(tmp_path: Path, size: int) -> None:
    data = b"x" * size
    work = partial(exchanged, by=echoed)
    assert (work(Unix(path=tmp_path / "s"), data) > run) == Ok(data)
    assert (work(Tcp(host="127.0.0.1", port=0), data) > run) == Ok(data)


def test_a_listener_removes_its_socket_file(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")
    for _ in range(2):
        work = exchanged(at, "again", by=echoed)
        assert (work > run) == Ok(b"again")
        assert not at.path.exists()


def test_connecting_to_nobody_fails(tmp_path: Path) -> None:
    closed = b"x" >> peer(Tcp(host="127.0.0.1", port=1)) > run
    assert isinstance(closed, Err)
    assert isinstance(closed.error, ConnectionRefusedError)
    absent = b"x" >> peer(Unix(path=tmp_path / "absent")) > run
    assert isinstance(absent, Err)
    assert isinstance(absent.error, FileNotFoundError)


def test_an_address_serves_one_listener(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")

    @do
    def both() -> Steps[Listener, Failure, Scope]:
        _ = yield from at >> listening
        reply = yield from at >> listening
        return reply

    found = both() > run
    assert isinstance(found, Err)
    assert isinstance(found.error, OSError)
    assert found.error.errno == EADDRINUSE


def test_a_request_too_long_for_a_packet_fails_at_the_sender(
    tmp_path: Path,
) -> None:
    at = Packets(path=tmp_path / "s")
    found = exchanged(at, b"x" * 70_000, by=echoed) > run
    assert isinstance(found, Err)
    assert isinstance(found.error, OSError)
    assert found.error.errno == EMSGSIZE


def test_a_server_reports_a_reply_it_could_not_send(
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
) -> None:
    at = Packets(path=tmp_path / "s")
    assert (exchanged(at, b"x", by=enlarged) > run) == Ok(b"")
    assert "Message too long" in capfd.readouterr().err


def test_a_server_reports_text_it_could_not_encode(
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
) -> None:
    at = Unix(path=tmp_path / "s")

    @do
    def asked() -> Steps[bytes, Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> serving(unencodable)).forked()
        reply = yield from b"x" >> peer(at)
        return reply

    assert (asked() > run) == Ok(b"")
    assert "Invalid UTF-8" in capfd.readouterr().err


def test_a_silent_server_can_be_given_a_limit(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")

    @do
    def waited() -> Steps[bytes, Failure | TimedOut, Scope]:
        _ = yield from at >> listening
        reply = yield from (b"x" >> peer(at)).limited(seconds=0.01)
        return reply

    assert (waited() > run) == Err(TimedOut(seconds=0.01))


def test_a_server_outlives_a_caller_that_hangs_up(
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
) -> None:
    at = Unix(path=tmp_path / "s")
    left = Event()

    @effect
    async def late(data: bytes) -> Ok[bytes]:
        _ = await left.wait()
        return Ok(data)

    @effect
    async def leaving(_: object) -> Ok[None]:
        left.set()
        await sleep(0.01)
        return Ok(None)

    @do
    def rude() -> Steps[None, Failure, Scope]:
        there = yield from at >> connected
        _ = yield from b"bye" >> there.wire

    @do
    def asked() -> Steps[bytes, Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> serving(late)).forked()
        fork = yield from rude().forked()
        _ = yield from fork.joined().merged()
        reply = yield from Ok(None) >> leaving >> still_there
        return reply

    def still_there(_: object) -> Effect[bytes, Failure]:
        return b"still here" >> peer(at)

    assert (asked() > run) == Ok(b"still here")
    _ = capfd.readouterr()


def test_accepting_runs_no_more_talks_than_allowed(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")
    running = Queue[None](maxsize=2)

    @effect
    async def counted(there: Connection) -> Result[bytes, OSError]:
        running.put_nowait(None)
        await sleep(0.005)
        running.get_nowait()
        return await there.wire.source()

    @do
    def asked() -> Steps[int, Failure, Scope]:
        listener = yield from at >> listening
        accept = accepting(counted, at_once=2)
        _ = yield from (listener >> accept).forked()
        calls = FrozenList(b"1", b"2", b"3", b"4", b"5", b"6")
        found = yield from Ok(calls) >> each(peer(at), at_once=6)
        return len(found)

    assert (asked() > run) == Ok(6)


def test_lines_keep_what_follows_the_line_that_was_taken(
    tmp_path: Path,
) -> None:
    at = Unix(path=tmp_path / "s")

    @do
    def sending(there: Connection) -> Steps[None, Failure]:
        _ = yield from "one\r\ntwo\nthree\nlast" >> there.wire

    @do
    def read() -> Steps[FrozenList[object], Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> accepting(sending)).forked()
        there = yield from at >> connected
        first = yield from there.lines ^ taken(2) ^ FrozenList
        piece = yield from there.pieces ^ FrozenList
        return FrozenList(*first, b"".join(piece))

    assert (read() > run) == Ok(FrozenList("one", "two", b"three\nlast"))


def test_packets_keep_each_message_whole(tmp_path: Path) -> None:
    at = Packets(path=tmp_path / "s")

    @do
    def sending(there: Connection) -> Steps[None, Failure]:
        _ = yield from (b"one", b"two") >> there.wire ^ FrozenList

    @do
    def read() -> Steps[FrozenList[bytes], Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> accepting(sending)).forked()
        there = yield from at >> connected
        reply = yield from there.pieces ^ FrozenList
        return reply

    assert (read() > run) == Ok(FrozenList(b"one", b"two"))


@do
def handed(
    at: Packets,
    *,
    secret: Path,
) -> Steps[tuple[Parcel, str], Failure, Scope]:
    @do
    def give(there: Connection) -> Steps[None, Failure, Scope]:
        opened = yield from entered(
            partial(secret.open, "rb"), catching=OSError
        )
        _ = yield from b"read this" >> there.handing(opened.fileno())

    listener = yield from at >> listening
    _ = yield from (listener >> accepting(give)).forked()
    there = yield from at >> connected
    parcel = yield from there.parcel
    place = Path(f"/proc/self/fd/{parcel.descriptor}")
    return parcel, (yield from File(place) >> text)


def test_a_message_can_hand_over_an_open_file(tmp_path: Path) -> None:
    secret = tmp_path / "secret"
    _ = secret.write_text("from the file")
    found = handed(Packets(path=tmp_path / "s"), secret=secret) > run
    assert isinstance(found, Ok)
    parcel, seen = found.value
    assert (parcel.data, seen) == (b"read this", "from the file")
    with pytest.raises(OSError, match="Bad file descriptor"):
        _ = fstat(parcel.descriptor)


def test_a_message_without_a_descriptor_is_no_parcel(tmp_path: Path) -> None:
    at = Packets(path=tmp_path / "s")

    @do
    def sending(there: Connection) -> Steps[None, Failure]:
        _ = yield from b"plain" >> there.wire

    @do
    def read() -> Steps[Parcel, Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> accepting(sending)).forked()
        there = yield from at >> connected
        reply = yield from there.parcel
        return reply

    found = read() > run
    assert isinstance(found, Err)
    assert isinstance(found.error, ConnectionError)
