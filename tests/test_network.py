from asyncio import Event, Queue, sleep
from errno import EADDRINUSE
from functools import partial
from pathlib import Path
from socket import AF_UNIX, socket
from typing import assert_type

import pytest

from std.collections import FrozenList
from std.consumers import drain, taken
from std.effect import Effect, Scope, Steps, TimedOut, do, effect
from std.files import Held, waiting
from std.network import (
    Connection,
    Listener,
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

type Lost = OSError | Malformed
type Failure = Lost | Held


@step
def echoed(data: bytes) -> bytes:
    return data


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
    _ = assert_type("x" >> peer(at), Effect[bytes, Lost])
    _ = assert_type(at >> connected, Effect[Connection, OSError, Scope])
    _ = assert_type(at >> listening, Effect[Listener, OSError | Held, Scope])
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
    def asked() -> Steps[bytes, Failure, Scope]:
        listener = yield from at >> listening
        _ = yield from (listener >> serving(echoed)).forked()
        second = yield from (at >> listening).merged()
        assert second == Held(path=tmp_path / "s.lock")
        reply = yield from b"still here" >> peer(at)
        return reply

    assert (asked() > run) == Ok(b"still here")


def test_a_waiting_listener_takes_over(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")
    began = Event()
    stopped = Event()

    @effect
    async def shortly(_: Listener) -> Ok[None]:
        began.set()
        await sleep(0.01)
        return Ok(stopped.set())

    @effect
    async def once_begun(_: object) -> Ok[Unix]:
        _ = await began.wait()
        return Ok(at)

    @do
    def asked() -> Steps[bool, Failure, Scope]:
        _ = yield from (at >> listening >> shortly ^ drain()).forked()
        _ = yield from Ok(None) >> once_begun >> waiting(listening)
        return stopped.is_set() and at.path.is_socket()

    assert (asked() > run) == Ok(True)


def left_behind(path: Path) -> None:
    with socket(AF_UNIX) as opened:
        opened.bind(str(path))


def test_a_socket_left_by_a_killed_server_is_replaced(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")
    left_behind(at.path)
    assert at.path.is_socket()
    assert (exchanged(at, b"x", by=echoed) > run) == Ok(b"x")


def test_a_socket_that_another_program_serves_is_kept(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "s")
    with socket(AF_UNIX) as other:
        other.bind(str(at.path))
        other.listen()
        found = at >> listening > run
        assert isinstance(found, Err)
        assert isinstance(found.error, OSError)
        assert found.error.errno == EADDRINUSE
        assert at.path.is_socket()


def test_a_file_at_the_address_is_kept(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "notes")
    _ = at.path.write_text("keep me")
    assert isinstance(at >> listening > run, Err)
    assert at.path.read_text() == "keep me"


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
    def sending(there: Connection) -> Steps[None, Lost]:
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
