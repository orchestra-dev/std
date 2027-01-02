from pathlib import Path
from typing import Final, final

from std.codec import Json, decode, encode
from std.collections import FrozenList, OrderedSequence
from std.consumers import taken
from std.effect import Scope, Steps, do
from std.files import Held, text
from std.network import (
    Connection,
    Tcp,
    Unix,
    accepting,
    connected,
    listening,
    peer,
    serving,
)
from std.record import record
from std.result import Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import step
lazy from std.network import Address


@final
@record
class Job:
    name: str
    size: int


@step
def doubled(job: Job) -> Job:
    return Job(name=job.name, size=job.size * 2)


def refusal(error: Malformed) -> str:
    return f"refused: {error.message}"


answer: Final = (decode(Json(Job)) >> doubled >> encode(Json(Job))).on(
    Malformed
) | refusal

type Lost = OSError | Malformed
type Failure = Lost | Held


@do
def asked(
    at: Address,
    jobs: OrderedSequence[Job],
) -> Steps[FrozenList[Job], Failure, Scope]:
    listener = yield from at >> listening
    _ = yield from (listener >> serving(answer)).forked()
    ask = encode(Json(Job)) >> peer(listener.address) >> decode(Json(Job))
    reply = yield from jobs >> ask ^ FrozenList
    return reply


def test_a_remote_call_is_an_ordinary_pipeline(tmp_path: Path) -> None:
    jobs = FrozenList(Job(name="a", size=1), Job(name="b", size=2))
    sizes = Ok(FrozenList(Job(name="a", size=2), Job(name="b", size=4)))
    assert (asked(Unix(path=tmp_path / "jobs"), jobs) > run) == sizes
    assert (asked(Tcp(host="localhost", port=0), jobs) > run) == sizes


@do
def asked_badly(at: Unix) -> Steps[str, Failure, Scope]:
    listener = yield from at >> listening
    _ = yield from (listener >> serving(answer)).forked()
    reply = yield from "not json" >> peer(at) >> text
    return reply


def test_a_server_says_what_a_bad_request_gets(tmp_path: Path) -> None:
    found = asked_badly(Unix(path=tmp_path / "jobs")) > run
    assert isinstance(found, Ok)
    assert found.value.startswith("refused: Invalid JSON")


@step
def shouted(row: str) -> str:
    return f"{row.upper()}\n"


@do
def greeted(there: Connection) -> Steps[None, Lost]:
    _ = yield from "ready\n" >> there.wire
    _ = yield from there.lines >> shouted >> there.wire ^ FrozenList


@do
def talked(at: Unix) -> Steps[FrozenList[str], Failure, Scope]:
    listener = yield from at >> listening
    _ = yield from (listener >> accepting(greeted)).forked()
    there = yield from at >> connected
    first = yield from there.lines ^ taken(1) ^ FrozenList
    _ = yield from ("one\n", "two\n") >> there.wire ^ FrozenList
    yield from there.finished
    rest = yield from there.lines ^ FrozenList
    return FrozenList(*first, *rest)


def test_an_open_connection_carries_a_conversation(tmp_path: Path) -> None:
    at = Unix(path=tmp_path / "talk")
    assert (talked(at) > run) == Ok(FrozenList("ready", "ONE", "TWO"))
