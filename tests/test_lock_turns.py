from asyncio import sleep
from collections.abc import Callable
from datetime import timedelta
from functools import partial
from os import umask
from pathlib import Path
from stat import S_IMODE
from typing import Final, Never, assert_type

from std.capabilities import retry
from std.collections import FrozenList
from std.consumers import ordered
from std.effect import Effect, Steps, TimedOut, do, effect, settled
from std.files import (
    File,
    Held,
    ensured_directory,
    exclusive,
    files_under,
    in_turn,
    locked,
    shared,
    waiting,
)
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import Spaced, take
from std.stream import Pipeline

type Note = Callable[[str], None]

turn: Final = in_turn >> waiting(exclusive())


@effect
async def slept(seconds: float) -> Result[None, Never]:
    return await sleep(seconds, Ok(None))


def lock_file(directory: Path) -> Path:
    return directory / "index.lock"


def queue_of(lock: Path) -> Path:
    return lock.with_name("index.lock.queue")


def tickets(lock: Path) -> Effect[FrozenList[Path], OSError]:
    return files_under(queue_of(lock)) ^ ordered(by=str) ^ FrozenList


@do
def worked(_: Path, *, name: str, note: Note) -> Steps[str, Never]:
    note(name)
    yield from slept(1)
    return name


@do
def arriving(
    lock: Path,
    *,
    at: float,
    name: str,
    note: Note,
) -> Steps[str, Held | OSError]:
    yield from slept(at)
    work = partial(worked, name=name, note=note)
    done = yield from (lock >> locked[turn](work))
    return done


def test_a_busy_lock_fails_at_once_unless_it_waits(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    clock = TestClock()
    start = clock.now()
    nothing = settled(Ok(None))
    for attempt in (exclusive(), shared()):
        busy = locked[lock >> exclusive()](locked[lock >> attempt](nothing))
        assert (busy > run(clock=clock)) == Err(Held(path=lock))
    assert clock.now() == start


def test_a_lock_can_wait_a_limited_number_of_times(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    thrice = retry(on=Held)[Spaced(seconds=0.05) >> take(3)]
    nothing = settled(Ok(None))
    inner = locked[lock >> thrice(exclusive())](nothing)
    clock = TestClock()
    start = clock.now()
    busy = locked[lock >> exclusive()](inner) > run(clock=clock)
    assert busy == Err(Held(path=lock))
    assert clock.now() - start == timedelta(seconds=0.15)


def test_waiters_in_turn_are_served_in_the_order_they_came(
    tmp_path: Path,
) -> None:
    lock = lock_file(tmp_path)
    served = list[str]()
    visit = partial(arriving, lock, note=served.append)
    first = visit(at=0, name="first")
    second = visit(at=0.02, name="second")
    third = visit(at=0.03, name="third")
    fourth = visit(at=0.9, name="fourth")
    everyone = fourth & third & second & first
    found = everyone > run(clock=TestClock())
    assert isinstance(found, Ok), found
    assert served == ["first", "second", "third", "fourth"]
    assert (tickets(lock) > run) == Ok(FrozenList[Path]())


def test_a_ticket_left_by_an_ended_process_does_not_block(
    tmp_path: Path,
) -> None:
    lock = lock_file(tmp_path)
    left = queue_of(lock) / "7"
    assert (left.parent >> ensured_directory > run) == Ok(None)
    assert (b"" >> File(left) > run) == Ok(b"")
    assert (tickets(lock) > run) == Ok(FrozenList(left))
    seen = lock >> locked[turn](tickets)
    assert (seen > run) == Ok(FrozenList(queue_of(lock) / "8"))
    assert (tickets(lock) > run) == Ok(FrozenList[Path]())


def test_a_waiter_that_gives_up_leaves_the_queue(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    impatient = lock >> locked[turn](tickets)
    gave_up = locked[lock >> exclusive()](impatient.limited(seconds=1))
    assert (gave_up > run(clock=TestClock())) == Err(TimedOut(seconds=1))
    assert (tickets(lock) > run) == Ok(FrozenList[Path]())


def test_telling_the_user_is_a_recovery_from_a_busy_lock(
    tmp_path: Path,
) -> None:
    lock = lock_file(tmp_path)
    told = list[str]()
    work = partial(worked, name="built", note=told.append)

    def queued(held: Held) -> Effect[str, Held | OSError]:
        told.append(f"waiting for {held.path.name}")
        return held.path >> locked[turn](work)

    build = locked[exclusive()](work).on(Held) | queued
    _ = assert_type(build, Pipeline[Path, str, OSError | Held])
    assert (lock >> build > run(clock=TestClock())) == Ok("built")
    assert told == ["built"]

    @do
    def later() -> Steps[str, Held | OSError]:
        yield from slept(0.5)
        done = yield from (lock >> build)
        return done

    both = locked[lock >> exclusive()](slept(1)) & later()
    assert (both > run(clock=TestClock())) == Ok((None, "built"))
    assert told == ["built", "waiting for index.lock", "built"]


def test_a_queue_folder_that_is_a_link_is_refused(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    queue_of(lock).symlink_to(elsewhere)
    found = lock >> locked[turn](tickets) > run
    assert isinstance(found, Err)
    assert isinstance(found.error, NotADirectoryError)
    assert (files_under(elsewhere) ^ FrozenList > run) == Ok(FrozenList[Path]())


def test_a_shared_lock_needs_only_read_access(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    lock.touch(mode=0o444)
    nothing = settled(Ok(None))
    assert (locked[lock >> shared()](nothing) > run) == Ok(None)


def test_a_lock_file_follows_the_umask(tmp_path: Path) -> None:
    lock = lock_file(tmp_path)
    nothing = settled(Ok(None))
    before = umask(0o002)
    try:
        assert (locked[lock >> exclusive()](nothing) > run) == Ok(None)
    finally:
        _ = umask(before)
    assert S_IMODE(lock.stat().st_mode) == 0o664
