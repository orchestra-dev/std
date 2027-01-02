from asyncio import sleep
from collections.abc import Callable
from datetime import timedelta
from functools import partial
from itertools import count
from os import umask
from pathlib import Path
from stat import S_IMODE
from typing import Final, Never, assert_type, final

from std.capabilities import retry
from std.collections import FrozenList
from std.consumers import ordered
from std.effect import Effect, Steps, TimedOut, do, effect, settled
from std.files import (
    File,
    Held,
    at_front,
    ensured_directory,
    exclusive,
    files_under,
    in_line,
    locked,
    shared,
    waiting,
)
from std.record import error, stateful
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import Spaced, take
from std.stream import Pipeline, aside

type Note = Callable[[str], None]

turn: Final = in_line >> waiting(at_front >> exclusive())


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
) -> Steps[str, OSError]:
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

    def queued(held: Held) -> Effect[str, OSError]:
        told.append(f"waiting for {held.path.name}")
        return held.path >> locked[turn](work)

    build = locked[exclusive()](work).on(Held) | queued
    _ = assert_type(build, Pipeline[Path, str, OSError])
    assert (lock >> build > run(clock=TestClock())) == Ok("built")
    assert told == ["built"]

    @do
    def later() -> Steps[str, OSError]:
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


@final
@error
class Cancelled:
    attempts: int


@final
@stateful
class Request:
    note: Note
    look: Callable[[], int]
    patience: int

    def told(self, _: object) -> Effect[None]:
        self.note("queued")
        return settled(Ok(None))

    def wanted(self, _: object) -> Effect[None, Cancelled]:
        attempts = self.look()
        if attempts > self.patience:
            return settled(Err(Cancelled(attempts=attempts)))
        return settled(Ok(None))


def patient[A, T, E, R](
    attempt: Pipeline[A, T, Held | E, R],
    *,
    request: Request,
) -> Pipeline[A, T, E | Cancelled, R]:
    told = Pipeline[A, object](request.told)
    wanted = Pipeline[A, object, Cancelled](request.wanted)

    def tried(value: A) -> Effect[T, E | Cancelled, R]:
        def queued(_: Held) -> Effect[T, E | Cancelled, R]:
            again = waiting(aside(wanted) >> attempt)
            return Ok(value) >> aside(told) >> again

        return (Ok(value) >> attempt).on(Held) | queued

    return Pipeline(tried)


def test_a_caller_can_speak_once_and_stop_while_in_line(
    tmp_path: Path,
) -> None:
    lock = lock_file(tmp_path)
    notes = list[str]()
    request = Request(
        note=notes.append, look=partial(next, count(1)), patience=3
    )
    mine = in_line >> patient(at_front >> exclusive(), request=request)
    queued = lock >> locked[mine](tickets)
    first = partial(worked, name="first", note=notes.append)

    @do
    def later() -> Steps[object, OSError | Cancelled]:
        yield from slept(0.5)
        found = yield from queued
        return found

    both = (lock >> locked[turn](first)) & later()
    assert (both > run(clock=TestClock())) == Err(Cancelled(attempts=4))
    assert notes == ["first", "queued"]
    assert (tickets(lock) > run) == Ok(FrozenList[Path]())
    calm = Request(note=notes.append, look=partial(next, count(1)), patience=0)
    free = in_line >> patient(at_front >> exclusive(), request=calm)
    assert isinstance(lock >> locked[free](tickets) > run, Ok)
    assert notes == ["first", "queued"]
