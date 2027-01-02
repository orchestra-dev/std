from asyncio import Queue, sleep
from contextlib import closing, contextmanager
from functools import partial
from pathlib import Path
from sqlite3 import (
    Connection,
    DataError,
    Error,
    OperationalError,
    ProgrammingError,
    connect,
)
from typing import Final, Never, assert_type, final
lazy from collections.abc import AsyncGenerator, Generator

import pytest

from std.capabilities import Capability, capability
from std.collections import FrozenList
from std.consumers import taken
from std.effect import Effect, Scope, TimedOut, entered
from std.result import Err, Ok, Result, catching
from std.runtime import TestClock, run
from std.stream import Pipeline, Stream, step, stream, streamed


@final
class Database: ...


db: Final = capability(Database, Connection)


def open_database(
    path: Path,
    *,
    opened: Queue[Connection],
) -> Effect[Connection, Error, Scope]:
    @contextmanager
    def database() -> Generator[Connection]:
        with closing(connect(path)) as connection:
            opened.put_nowait(connection)
            yield connection

    return entered(database, catching=Error)


@catching(Error)
def count_rows(connection: Connection) -> int:
    match connection.execute("SELECT count(*) FROM items").fetchall():
        case [(int(count),)]:
            return count
        case _:
            message = "expected a single count"
            raise DataError(message)


@step
def summary(_: Path) -> Effect[int, Error, Capability[Connection, Database]]:
    return db >> count_rows


@catching(Error)
def contains(connection: Connection, *, item: int) -> bool:
    query = "SELECT 1 FROM items WHERE id = ?"
    return connection.execute(query, (item,)).fetchone() is not None


@step
def exists(item: int) -> Effect[bool, Error, Capability[Connection, Database]]:
    return db >> partial(contains, item=item)


def populated(path: Path) -> Path:
    with closing(connect(path)) as connection, connection:
        _ = connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        _ = connection.execute("INSERT INTO items VALUES (1), (2)")
    return path


def assert_closed(opened: Queue[Connection]) -> None:
    connection = opened.get_nowait()
    assert opened.empty()
    with pytest.raises(ProgrammingError, match="closed"):
        _ = connection.execute("SELECT 1")


def test_summary_closes_before_publication(tmp_path: Path) -> None:
    opened = Queue[Connection]()
    acquire = partial(open_database, opened=opened)

    def publish(count: int) -> str:
        assert_closed(opened)
        return f"{count} items"

    read_summary = db[acquire](summary)
    _ = assert_type(read_summary, Pipeline[Path, int, Error])
    path = populated(tmp_path / "items.db")
    report = path >> read_summary >> publish
    _ = assert_type(report, Effect[str, Error])
    assert opened.empty()
    for _ in range(2):
        assert (report > run) == Ok("2 items")


def test_acquisition_and_query_failures_skip_publication(
    tmp_path: Path,
) -> None:
    opened = Queue[Connection]()
    acquire = partial(open_database, opened=opened)

    def publish(_: int) -> str:
        pytest.fail("published a failed read")

    report = db[acquire](summary) >> publish
    missing = tmp_path / "missing" / "items.db" >> report > run
    assert missing.failing_as(type) == Err(OperationalError)
    assert opened.empty()
    empty = tmp_path / "empty.db" >> report > run
    assert empty.failing_as(type) == Err(OperationalError)
    assert_closed(opened)


@stream
async def delayed_ids() -> AsyncGenerator[Result[int, Never]]:
    yield Ok(1)
    yield await sleep(10, Ok(2))


def test_one_connection_per_subscription(tmp_path: Path) -> None:
    opened = Queue[Connection]()
    acquire = partial(open_database, opened=opened)
    path = populated(tmp_path / "items.db")
    during = db.built_by(acquire(path))
    rows = during(streamed((1, 3)) >> exists)
    _ = assert_type(rows, Stream[bool, Error])
    assert opened.empty()
    assert (rows ^ FrozenList > run) == Ok(FrozenList.of((True, False)))
    assert_closed(opened)
    assert (rows ^ taken(1) ^ FrozenList > run) == Ok(FrozenList.of((True,)))
    assert_closed(opened)
    waiting = during(delayed_ids() >> exists) ^ FrozenList
    assert (waiting.limited(seconds=1) > run(clock=TestClock())) == Err(
        TimedOut(seconds=1)
    )
    assert_closed(opened)


def test_failed_query_closes_the_subscription(tmp_path: Path) -> None:
    opened = Queue[Connection]()
    acquire = partial(open_database, opened=opened)
    during = db.built_by(acquire(tmp_path / "empty.db"))
    rows = during(streamed((1, 2)) >> exists)
    assert (rows ^ FrozenList > run).failing_as(type) == Err(OperationalError)
    assert_closed(opened)
