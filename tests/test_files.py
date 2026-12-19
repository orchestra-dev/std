from asyncio import Event, Queue, sleep
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta
from errno import EFBIG, EIO
from functools import partial
from operator import neg
from os import mkfifo
from pathlib import Path
from resource import RLIMIT_FSIZE, getrlimit, setrlimit
from secrets import token_hex
from signal import SIG_IGN, SIGXFSZ, signal
from tempfile import gettempdir
from typing import Final, Never, assert_type, final

import pytest

from std import _subscription
from std._file_publication import publish_bytes
from std.capabilities import Provider, capability, scoped
from std.codec import as_type, as_value, decode_text, json
from std.collections import FrozenList
from std.consumers import collect
from std.effect import (
    Clock,
    ClockPort,
    Effect,
    Fork,
    Random,
    Scope,
    Service,
    Steps,
    do,
    effect,
    retry,
    settled,
)
from std.files import (
    FileKind,
    Held,
    WriteMode,
    allocate_directory,
    file_kind,
    file_size,
    locked,
    read_bytes,
    read_toml,
    temp_directory,
    write_bytes,
)
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import Linear, take
from std.schema import Malformed
from std.stream import pipe, step, streamed

type Ending = Callable[[Path], Effect[object, object]]


@effect
async def slept(seconds: float) -> Result[None, Never]:
    return await sleep(seconds, Ok(None))


def now(clock: ClockPort) -> datetime:
    return clock.now()


@final
class Lock(Service[None]): ...


def lock_at(
    path: Path, *, wait: bool = True, shared: bool = False
) -> Provider[Lock, Held | OSError]:
    return Provider(Lock.built_by(locked(path, wait=wait, shared=shared)))


lock: Final = capability(Lock, type(None))


@do
def increment(total: Path, *, amount: int = 1) -> Steps[int, OSError]:
    previous = yield from (total >> read_bytes >> int)
    value = previous + amount
    contents = str(value).encode()
    yield from (contents >> write_bytes(total))
    return value


def test_two_streams_update_a_total_one_item_at_a_time(tmp_path: Path) -> None:
    total = tmp_path / "total"
    _ = total.write_bytes(b"0")
    left_items = (total, total)
    right_items = (total, total)
    write = lock(locked)[increment]
    left = left_items >> write
    right = right_items >> write
    plan = (left + right) ^ collect()
    _ = assert_type(plan, Effect[FrozenList[int], Held | OSError])
    assert total.read_bytes() == b"0"

    found = plan > run
    assert isinstance(found, Ok)
    assert sorted(found.value) == [1, 2, 3, 4]
    assert total.read_bytes() == b"4"


def test_each_counter_is_locked_independently(tmp_path: Path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    _ = first.write_bytes(b"0")
    _ = second.write_bytes(b"0")
    try_lock = partial(locked, wait=False)
    write = lock(try_lock)[partial(increment, amount=2)]
    work = (first, second) >> write ^ collect()

    assert (lock_at(second)[work] > run) == Err(Held(path=second))
    assert first.read_bytes() == b"2"
    assert second.read_bytes() == b"0"


@step
def add_two(total: Path) -> Effect[int, Held | OSError, Scope]:
    return locked(total, wait=False) >> increment(total, amount=2)


def updated_counters(
    first: Path, second: Path
) -> Effect[FrozenList[int], Held | OSError, Random]:
    return (first, second) >> (
        add_two >> scoped >> retry(Linear(seconds=0.002) >> take(3), on=Held)
    ) ^ collect()


def test_retrying_the_second_lock_keeps_the_first_increment_once(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first", tmp_path / "second"
    _ = first.write_bytes(b"0")
    _ = second.write_bytes(b"0")
    clock = TestClock()
    start = clock.now()
    owner = holding(second, seconds=0.008)
    updates = slept(0.001) >> updated_counters(first, second)
    assert run(owner & updates, clock=clock, core_limit=1) == Ok((
        None,
        FrozenList((2, 2)),
    ))
    assert clock.now() - start == timedelta(milliseconds=13)
    assert first.read_bytes() == second.read_bytes() == b"2"


def test_separate_stream_locks_allow_both_items_to_be_in_flight(
    tmp_path: Path,
) -> None:
    left_inside, right_inside = Event(), Event()

    @effect
    async def meet(
        value: int, *, inside: Event, peer: Event
    ) -> Result[int, Never]:
        inside.set()
        _ = await peer.wait()
        return Ok(value)

    first = lock_at(tmp_path / "left.lock")
    second = lock_at(tmp_path / "right.lock")
    left = (1,) >> first[partial(meet, inside=left_inside, peer=right_inside)]
    right = (2,) >> second[partial(meet, inside=right_inside, peer=left_inside)]
    result = (left + right ^ collect()).limited(seconds=5) > run
    assert isinstance(result, Ok)
    assert sorted(result.value) == [1, 2]


def test_item_lock_releases_before_the_next_pipeline_step(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path)
    guard = lock_at(path)
    probe = lock_at(path, wait=False)

    source = (1, 2) >> guard[neg] >> probe[neg]
    assert (source ^ collect() > run) == Ok((1, 2))


def test_whole_stream_lock_releases_when_the_consumer_stops(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path)
    guard = lock_at(path)
    guarded = guard[(1, 2) >> pipe]

    def probe_while_open(_: int) -> Effect[None, Held | OSError]:
        return probed(path)

    assert (guarded >> probe_while_open ^ collect() > run) == Err(
        Held(path=path)
    )
    assert (guarded.taken(1) ^ collect() > run) == Ok((1,))
    assert (probed(path) > run) == Ok(None)


def test_competing_stream_skips_its_step_on_contention(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    inside = Event()
    entered_contender = Event()
    guard = lock_at(path)
    probe = lock_at(path, wait=False)

    @effect
    async def hold(value: int) -> Result[int, Never]:
        inside.set()
        _ = await Event().wait()
        return Ok(value)

    @effect
    async def after_owner(value: int) -> Result[int, Never]:
        _ = await inside.wait()
        return Ok(value)

    def observed(value: int) -> int:
        entered_contender.set()
        return value

    owner = (1,) >> guard[hold]
    contender = (2,) >> pipe >> after_owner >> probe[observed]
    result = (owner + contender ^ collect()).limited(seconds=5) > run
    assert result == Err(Held(path=path))
    assert not entered_contender.is_set()
    assert (probed(path) > run) == Ok(None)


def probed(path: Path) -> Effect[None, Held | OSError]:
    return lock_at(path, wait=False)[Lock.need()]


def succeeded(path: Path) -> Effect[None, Held | OSError]:
    return lock_at(path)[Lock.need()]


def failed(path: Path) -> Effect[None, Held | OSError | str]:
    return lock_at(path)[settled(Err("broken"))]


def interrupted(path: Path) -> Effect[None, object]:
    return holding(path, seconds=3600).limited(seconds=1)


def holding(path: Path, *, seconds: float) -> Effect[None, Held | OSError]:
    return lock_at(path)[slept(seconds)]


def waiting(path: Path) -> Effect[datetime, Held | OSError, Clock]:
    return slept(0.5) >> succeeded(path) >> Clock.need() >> now


def lock_file(directory: Path) -> Path:
    return directory / "work.lock"


def test_a_held_lock_is_not_taken_without_waiting(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    assert run(locked(path) >> probed(path)) == Err(Held(path=path))


def test_two_shared_locks_hold_at_once(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    shared_twice = locked(path, shared=True) >> locked(
        path, shared=True, wait=False
    )
    assert run(shared_twice) == Ok(None)


def both_shared(path: Path) -> Effect[None, Held | OSError]:
    return lock_at(path, shared=True)[probed(path)]


def outer_shared(path: Path) -> Effect[None, Held | OSError]:
    return lock_at(path, shared=True)[Lock.need()] >> probed(path)


@pytest.mark.parametrize("inner", [both_shared, outer_shared])
def test_a_shared_lock_keeps_out_an_exclusive_one(
    tmp_path: Path, inner: Callable[[Path], Effect[None, Held | OSError]]
) -> None:
    path = lock_file(tmp_path)
    assert run(lock_at(path, shared=True)[inner(path)]) == Err(Held(path=path))


@pytest.mark.parametrize("ended", [succeeded, failed, interrupted])
def test_a_lock_is_free_once_its_scope_ends(
    tmp_path: Path, ended: Ending
) -> None:
    path = lock_file(tmp_path)
    flow = ended(path).exited() >> probed(path)
    assert run(flow, clock=TestClock()) == Ok(None)


def test_a_waiting_lock_is_taken_once_the_holder_ends(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    start = datetime(2026, 1, 1).astimezone()
    raced = holding(path, seconds=1) & waiting(path)
    match run(raced, clock=TestClock(start=start)):
        case Ok((None, taken)):
            assert (
                timedelta(seconds=1) <= taken - start < timedelta(seconds=1.1)
            )
        case other:
            pytest.fail(f"expected the lock, got {other!r}")


def test_a_lock_in_a_missing_directory_is_not_found(tmp_path: Path) -> None:
    path = lock_file(tmp_path / "missing")
    match run(probed(path)):
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


type Seen = Queue[Path]


def made_then_succeeded(seen: Seen) -> Effect[None, OSError]:
    return _subscription.effect_scope(temp_directory() >> seen.put_nowait)


def made_then_failed(seen: Seen) -> Effect[None, OSError | str]:
    return _subscription.effect_scope(
        temp_directory() >> seen.put_nowait >> Err("broken")
    )


def made_then_interrupted(seen: Seen) -> Effect[None, object]:
    made = temp_directory() >> seen.put_nowait >> slept(3600)
    return _subscription.effect_scope(made).limited(seconds=1)


@pytest.mark.parametrize(
    "ended", [made_then_succeeded, made_then_failed, made_then_interrupted]
)
def test_a_temp_directory_is_removed_once_its_scope_ends(
    ended: Callable[[Seen], Effect[None, object]],
) -> None:
    seen: Seen = Queue()
    _ = run(ended(seen).exited(), clock=TestClock())
    assert (seen.qsize(), seen.get_nowait().exists()) == (1, False)


@final
@record
class Made:
    exists: bool
    name: str


def made_directory(directory: Path) -> Made:
    return Made(exists=directory.is_dir(), name=directory.name)


def test_each_run_creates_a_directory_owned_by_the_caller(
    tmp_path: Path,
) -> None:
    allocate = allocate_directory(prefix="logs-", inside=tmp_path)
    assert not tuple(tmp_path.iterdir())
    match run(allocate), run(allocate):
        case Ok(first), Ok(second):
            assert first != second
            for path in (first, second):
                assert path.is_dir()
                assert path.parent == tmp_path
                assert path.name.startswith("logs-")
        case other:
            pytest.fail(f"expected two directories, got {other!r}")


def test_allocating_a_directory_reports_a_missing_parent(
    tmp_path: Path,
) -> None:
    match run(allocate_directory(inside=tmp_path / "missing")):
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


def test_a_temp_directory_is_created_in_the_chosen_parent(
    tmp_path: Path,
) -> None:
    match run(temp_directory(inside=tmp_path)):
        case Ok(path):
            assert path.parent == tmp_path
        case other:
            pytest.fail(f"expected a directory, got {other!r}")


def test_a_temp_directory_exists_in_its_scope_named_with_its_prefix() -> None:
    match run(temp_directory(prefix="lane-") >> made_directory):
        case Ok(Made(exists=True, name=name)):
            assert name.startswith("lane-")
        case other:
            pytest.fail(f"expected a directory, got {other!r}")


@final
@record
class Config:
    name: str


def test_read_bytes_reads_the_file_when_run(tmp_path: Path) -> None:
    path = tmp_path / "payload"
    read = read_bytes(path)
    missing = run(read)
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    payload = bytes((0, 255, 13, 10))
    _ = path.write_bytes(payload)
    assert run(read) == Ok(payload)


def test_write_bytes_runs_against_the_path_at_execution(tmp_path: Path) -> None:
    path = tmp_path / "missing" / "payload"
    payload = bytes((255, 0))
    write = write_bytes(path, payload)
    missing = run(write)
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    path.parent.mkdir()
    assert run(write) == Ok(None)
    assert run(read_bytes(path)) == Ok(payload)


def test_write_bytes_truncates_only_when_run(tmp_path: Path) -> None:
    path = tmp_path / "payload"
    _ = path.write_bytes(b"old")
    empty = write_bytes(path, b"")
    assert path.read_bytes() == b"old"
    assert run(empty) == Ok(None)
    assert path.read_bytes() == b""


def test_append_creates_and_retains_existing_bytes(tmp_path: Path) -> None:
    path = tmp_path / "log"
    append = write_bytes(path, b"\xff", mode="append")
    assert not path.exists()
    assert run(append) == Ok(None)
    assert run(append) == Ok(None)
    assert path.read_bytes() == b"\xff\xff"


def test_replace_publishes_a_new_inode_with_existing_permissions(
    tmp_path: Path,
) -> None:
    path = tmp_path / "cache"
    replace = write_bytes(path, b"new", mode="replace")
    assert not path.exists()
    assert run(write_bytes(path, b"old", mode="replace")) == Ok(None)
    assert path.stat().st_mode & 0o077 == 0
    path.chmod(0o640)
    with path.open("rb") as previous:
        assert run(replace) == Ok(None)
        assert previous.read() == b"old"
    assert path.stat().st_mode & 0o777 == 0o640
    assert path.read_bytes() == b"new"


def test_replace_swaps_a_symlink_and_preserves_its_target(
    tmp_path: Path,
) -> None:
    original = tmp_path / "original"
    original.touch(mode=0o644)
    path = tmp_path / "cache"
    path.symlink_to(original)
    assert run(write_bytes(path, b"new", mode="replace")) == Ok(None)
    assert not path.is_symlink()
    assert path.read_bytes() == b"new"
    assert original.read_bytes() == b""


def test_create_preserves_the_first_complete_payload(tmp_path: Path) -> None:
    path = tmp_path / "marker"

    def attempt(payload: bytes) -> tuple[bytes, Result[None, OSError]]:
        create = write_bytes(path, payload, mode="exclusive")
        return payload, run(create, core_limit=1)

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = tuple(workers.map(attempt, (b"first", b"second")))
    assert [
        payload for payload, result in results if isinstance(result, Ok)
    ] == [path.read_bytes()]
    assert [
        type(result.error) for _, result in results if isinstance(result, Err)
    ] == [FileExistsError]
    assert tuple(tmp_path.iterdir()) == (path,)


def test_cleanup_failure_preserves_publication_outcome(tmp_path: Path) -> None:
    def failed_unlink(stage: Path) -> None:
        raise PermissionError(stage)

    path = tmp_path / "marker"
    publish_bytes(path, b"winner", exclusive=True, unlink=failed_unlink)
    with pytest.raises(FileExistsError):
        publish_bytes(path, b"loser", exclusive=True, unlink=failed_unlink)
    assert path.read_bytes() == b"winner"


@pytest.mark.parametrize("mode", ["truncate", "exclusive", "replace", "append"])
def test_byte_operations_report_missing_parent(
    mode: WriteMode, tmp_path: Path
) -> None:
    result = run(write_bytes(tmp_path / "missing" / "data", b"", mode=mode))
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)


def size_limited_write(path: Path, mode: WriteMode) -> int | None:
    previous_signal = signal(SIGXFSZ, SIG_IGN)
    soft_limit, hard_limit = getrlimit(RLIMIT_FSIZE)
    try:
        setrlimit(RLIMIT_FSIZE, (3, hard_limit))
        result = run(write_bytes(path, b"123456", mode=mode), core_limit=1)
    finally:
        setrlimit(RLIMIT_FSIZE, (soft_limit, hard_limit))
        _ = signal(SIGXFSZ, previous_signal)
    assert isinstance(result, Err)
    return result.error.errno


@pytest.mark.parametrize(
    ("mode", "initial", "expected", "error_number"),
    [
        ("truncate", b"old", b"123", EFBIG),
        ("append", b"x", b"x12", EIO),
        ("exclusive", None, None, EFBIG),
        ("replace", b"old", b"old", EFBIG),
    ],
)
def test_failed_write_preserves_the_mode_guarantee(
    tmp_path: Path,
    mode: WriteMode,
    initial: bytes | None,
    expected: bytes | None,
    error_number: int,
) -> None:
    target = tmp_path / "payload"
    if initial is not None:
        _ = target.write_bytes(initial)
    with ProcessPoolExecutor(max_workers=1) as worker:
        assert (
            worker.submit(size_limited_write, target, mode).result()
            == error_number
        )
    if expected is None:
        assert tuple(tmp_path.iterdir()) == ()
    else:
        assert tuple(tmp_path.iterdir()) == (target,)
        assert target.read_bytes() == expected


def test_failed_replacement_leaves_a_directory_and_its_contents(
    tmp_path: Path,
) -> None:
    target = tmp_path / "directory"
    target.mkdir()
    child = target / "original"
    _ = child.write_bytes(b"old")
    result = run(write_bytes(target, b"new", mode="replace"))
    assert isinstance(result, Err)
    assert isinstance(result.error, IsADirectoryError)
    assert tuple(tmp_path.iterdir()) == (target,)
    assert child.read_bytes() == b"old"


def export_config(
    source: Path, target: Path
) -> Effect[None, Held | OSError | Malformed, Random]:
    return (
        locked(source.with_suffix(".lock"), wait=False, shared=True)
        >> read_toml(source, Config)
        >> scoped
        >> retry(
            Linear(seconds=0.002) >> take(2),
            on=(Held, FileNotFoundError),
        )
        >> as_value[json.Value]
        >> json.encode
        >> str.encode
        >> write_bytes(target, mode="replace")
    )


def test_the_reader_retries_a_busy_lock_then_a_missing_config(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tool.toml"
    gate = path.with_suffix(".lock")
    owner = holding(gate, seconds=0.002)
    writer = (
        slept(0.005)
        >> locked(gate, wait=False)
        >> write_bytes(path, b'name = "lane"', mode="replace")
        >> scoped
    )
    target = tmp_path / "tool.json"
    reader = slept(0.001) >> export_config(path, target)
    clock = TestClock()
    start = clock.now()
    found = run((owner & writer) & reader, clock=clock, core_limit=1)
    assert found == Ok(((None, None), None))
    assert (
        target >> read_bytes >> decode_text >> json.decode >> as_type[Config]
        > run
    ) == Ok(Config(name="lane"))
    assert clock.now() - start == timedelta(milliseconds=7)
    assert run(probed(gate), core_limit=1) == Ok(None)


def test_a_malformed_config_does_not_consume_a_retry(tmp_path: Path) -> None:
    path = tmp_path / "tool.toml"
    _ = path.write_bytes(b"name = 3")
    target = tmp_path / "tool.json"
    _ = target.write_bytes(b"previous")
    clock = TestClock()
    start = clock.now()
    found = run(export_config(path, target), clock=clock, core_limit=1)
    assert isinstance(found, Err)
    assert isinstance(found.error, Malformed)
    assert str(path) in found.error.message
    assert target.read_bytes() == b"previous"
    assert clock.now() == start


def test_the_last_error_survives_a_change_in_failure_kind(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tool.toml"
    owner = holding(path.with_suffix(".lock"), seconds=0.002)
    reader = slept(0.001) >> export_config(path, tmp_path / "tool.json")
    clock = TestClock()
    start = clock.now()
    found = run(owner & reader, clock=clock, core_limit=1)
    assert found.failing_as(type) == Err(FileNotFoundError)
    assert clock.now() - start == timedelta(milliseconds=7)


def test_a_missing_output_directory_does_not_retry_the_read(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tool.toml"
    _ = path.write_bytes(b'name = "lane"')
    clock = TestClock()
    start = clock.now()
    found = run(
        export_config(path, tmp_path / "absent" / "tool.json"),
        clock=clock,
        core_limit=1,
    )
    assert found.failing_as(type) == Err(FileNotFoundError)
    assert clock.now() == start


def test_a_toml_file_reads_into_its_schema(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    _ = path.write_text('name = "lane"')
    assert run(read_toml(path, Config)) == Ok(Config(name="lane"))


def test_a_toml_file_refusal_starts_with_its_path(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    _ = path.write_text("name = 3")
    refused = "Invalid TOML for Config: name: expected a valid string"
    assert run(read_toml(path, Config)) == Err(
        Malformed(message=f"{path}: {refused}")
    )


def test_a_missing_toml_file_is_not_found(tmp_path: Path) -> None:
    match run(read_toml(tmp_path / "absent.toml", Config)):
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


def made_with(prefix: str) -> bool:
    return any(Path(gettempdir()).glob(f"{prefix}*"))


def descriptor_at(entry: Path, *, path: Path) -> bool:
    try:
        return entry.readlink() == path
    except FileNotFoundError:
        return False


def count_opened_at(path: Path, _found: object = None) -> int:
    entries = Path("/proc/self/fd").iterdir()
    return sum(descriptor_at(entry, path=path) for entry in entries)


def opened_at(path: Path) -> bool:
    return count_opened_at(path) > 0


@effect
async def interrupted_once(
    done: Callable[[], bool], fork: Fork[None, object]
) -> Result[None, Never]:
    for _ in range(100_000):
        if done():
            return await fork.interrupted()
        await sleep(0)
    pytest.fail("the acquisition never reached the OS")


def cancelled_at_the_gate(
    acquired: Effect[object, object, Scope], *, done: Callable[[], bool]
) -> Effect[None, Never]:
    waiting = _subscription.effect_scope(acquired >> slept(3600)).forked()
    return _subscription.effect_scope(
        waiting >> partial(interrupted_once, done)
    )


def test_a_failed_probe_closes_its_descriptor_before_its_scope_closes(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path).resolve()
    attempt = locked(path, wait=False) | Ok(None)
    flow = locked(path) >> attempt >> partial(count_opened_at, path)
    assert run(flow) == Ok(1)


def test_a_temp_directory_made_after_its_waiter_left_is_removed() -> None:
    prefix = f"std-gate-{token_hex(4)}-"
    flow = cancelled_at_the_gate(
        temp_directory(prefix=prefix), done=partial(made_with, prefix)
    )
    assert (run(flow), made_with(prefix)) == (Ok(None), False)


def test_a_lock_file_opened_after_its_waiter_left_is_closed(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path).resolve()
    flow = cancelled_at_the_gate(locked(path), done=path.exists)
    assert (run(flow), opened_at(path)) == (Ok(None), False)


def test_file_sizes_deliver_each_size_and_report_a_missing_path(
    tmp_path: Path,
) -> None:
    short = tmp_path / "short"
    long = tmp_path / "long"
    _ = long.write_bytes(b"long")
    _ = short.write_bytes(b"x")
    sizes = run(streamed((long, short)) >> file_size ^ collect())
    assert isinstance(sizes, Ok)
    assert sorted(sizes.value) == [1, 4]
    missing = tmp_path / "missing"
    result = run(streamed((short, missing)) >> file_size ^ collect())
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)
    assert str(missing) in str(result.error)


def test_file_kind_reports_the_resolved_target(tmp_path: Path) -> None:
    regular = tmp_path / "file"
    regular.touch()
    fifo = tmp_path / "fifo"
    mkfifo(fifo)
    link = tmp_path / "link"
    link.symlink_to(tmp_path)
    assert run(file_kind(regular)) == Ok(FileKind.REGULAR)
    assert run(file_kind(link)) == Ok(FileKind.DIRECTORY)
    assert run(file_kind(fifo)) == Ok(FileKind.OTHER)


def test_file_kind_keeps_lookup_errors(tmp_path: Path) -> None:
    link = tmp_path / "dangling"
    link.symlink_to(tmp_path / "absent")
    missing = run(file_kind(link))
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    regular = tmp_path / "file"
    regular.touch()
    blocked = run(file_kind(regular / "nested"))
    assert isinstance(blocked, Err)
    assert isinstance(blocked.error, NotADirectoryError)
