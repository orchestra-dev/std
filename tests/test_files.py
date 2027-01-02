from asyncio import Event, Queue, sleep
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta
from errno import EFBIG, EIO
from functools import partial
from operator import neg
from os import getpid, mkfifo
from pathlib import Path
from resource import RLIMIT_FSIZE, getrlimit, setrlimit
from signal import SIG_IGN, SIGXFSZ, signal
from tempfile import gettempdir
from typing import Final, Literal, Never, assert_type, final

import pytest

from std import _subscription
from std._file_publication import publish_bytes
from std.capabilities import capability, retry
from std.codec import Json, Tags, Toml, decode, encode
from std.collections import FrozenList
from std.consumers import find_where, taken
from std.effect import (
    Clock,
    ClockPort,
    Effect,
    Environment,
    Exit,
    Fork,
    Scope,
    Steps,
    TimedOut,
    do,
    effect,
    settled,
)
from std.files import (
    FileKind,
    Held,
    WriteMode,
    allocate_directory,
    exclusive,
    file_kind,
    file_size,
    locked,
    read,
    resolved_path,
    shared,
    temp_directory,
    with_suffix,
    write,
)
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schedule import Linear, take
from std.schema import Malformed
from std.stream import Pipeline, PipelineWriter, Stream, pipe, streamed
from tests.tool_files import Config, export_config

type Ending = Callable[[Path], Effect[object, object]]


@effect
async def slept(seconds: float) -> Result[None, Never]:
    return await sleep(seconds, Ok(None))


def now(clock: ClockPort) -> datetime:
    return clock.now()


@do
def increment(total: Path, *, amount: int = 1) -> Steps[int, OSError]:
    previous = yield from (total >> read(bytes) >> int)
    value = previous + amount
    contents = str(value).encode()
    yield from (contents >> write(bytes) >> total)
    return value


def test_two_streams_update_a_total_one_item_at_a_time(tmp_path: Path) -> None:
    total = tmp_path / "total"
    _ = total.write_bytes(b"0")
    left_items = (total, total)
    right_items = (total, total)
    update = locked[exclusive()](increment)
    left = left_items >> update
    right = right_items >> update
    plan = (left + right) ^ FrozenList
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
    update = locked[exclusive(wait=False)](partial(increment, amount=2))
    work = (first, second) >> update ^ FrozenList

    assert (locked[second >> exclusive()](work) > run) == Err(Held(path=second))
    assert first.read_bytes() == b"2"
    assert second.read_bytes() == b"0"


two_more: Final = partial(increment, amount=2)
update_counter: Final = retry(on=Held)[Linear(seconds=0.002) >> take(3)](
    locked[exclusive(wait=False)](two_more)
)


@do
def delayed[T, E, R](seconds: float, work: Effect[T, E, R]) -> Steps[T, E, R]:
    yield from slept(seconds)
    finished = yield from work
    return finished


def test_retrying_the_second_lock_keeps_the_first_increment_once(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first", tmp_path / "second"
    _ = first.write_bytes(b"0")
    _ = second.write_bytes(b"0")
    clock = TestClock()
    start = clock.now()
    owner = holding(second, seconds=0.008)
    updates = delayed(0.001, (first, second) >> update_counter ^ FrozenList)
    _ = assert_type(updates, Effect[FrozenList[int], Held | OSError])
    assert (owner & updates > run(clock=clock, core_limit=1)) == Ok((
        None,
        FrozenList(2, 2),
    ))
    assert clock.now() - start == timedelta(milliseconds=13)
    assert first.read_bytes() == second.read_bytes() == b"2"


def test_separate_stream_locks_allow_both_items_to_be_in_flight(
    tmp_path: Path,
) -> None:
    left_inside, right_inside = Event(), Event()

    @effect
    async def meet(
        value: int,
        *,
        inside: Event,
        peer: Event,
    ) -> Result[int, Never]:
        inside.set()
        _ = await peer.wait()
        return Ok(value)

    first = locked[tmp_path / "left.lock" >> exclusive()]
    second = locked[tmp_path / "right.lock" >> exclusive()]
    left = (1,) >> first(partial(meet, inside=left_inside, peer=right_inside))
    right = (2,) >> second(partial(meet, inside=right_inside, peer=left_inside))
    result = (left + right ^ FrozenList).limited(seconds=5) > run
    assert isinstance(result, Ok)
    assert sorted(result.value) == [1, 2]


def test_item_lock_releases_before_the_next_pipeline_step(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path)
    guard = locked[path >> exclusive()]
    probe = locked[path >> exclusive(wait=False)]

    source = (1, 2) >> guard(neg) >> probe(neg)
    assert (source ^ FrozenList > run) == Ok((1, 2))


def test_whole_stream_lock_releases_when_the_consumer_stops(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path)
    guard = locked[path >> exclusive()]
    guarded = guard((1, 2) >> pipe)

    def probe_while_open(_: int) -> Effect[None, Held | OSError]:
        return probed(path)

    assert (guarded >> probe_while_open ^ FrozenList > run) == Err(
        Held(path=path)
    )
    assert (guarded ^ taken(1) ^ FrozenList > run) == Ok((1,))
    assert (probed(path) > run) == Ok(None)


def test_competing_stream_skips_its_step_on_contention(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    inside = Event()
    entered_contender = Event()
    guard = locked[path >> exclusive()]
    probe = locked[path >> exclusive(wait=False)]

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

    owner = (1,) >> guard(hold)
    contender = (2,) >> pipe >> after_owner >> probe(observed)
    result = (owner + contender ^ FrozenList).limited(seconds=5) > run
    assert result == Err(Held(path=path))
    assert not entered_contender.is_set()
    assert (probed(path) > run) == Ok(None)


def probed(path: Path) -> Effect[None, Held | OSError]:
    nothing = settled(Ok(None))
    return locked[path >> exclusive(wait=False)](nothing)


def succeeded(path: Path) -> Effect[None, Held | OSError]:
    nothing = settled(Ok(None))
    return locked[path >> exclusive()](nothing)


def failed(path: Path) -> Effect[None, Held | OSError | str]:
    broken = settled(Err("broken"))
    return locked[path >> exclusive()](broken)


def interrupted(path: Path) -> Effect[None, object]:
    return holding(path, seconds=3600).limited(seconds=1)


def holding(path: Path, *, seconds: float) -> Effect[None, Held | OSError]:
    return locked[path >> exclusive()](slept(seconds))


@do
def waiting(path: Path) -> Steps[datetime, Held | OSError, Clock]:
    yield from delayed(0.5, succeeded(path))
    time = yield from Clock.need() >> now
    return time


def lock_file(directory: Path) -> Path:
    return directory / "work.lock"


def test_a_held_lock_is_not_taken_without_waiting(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    assert (locked[path >> exclusive()](probed(path)) > run) == Err(
        Held(path=path)
    )


def test_a_consumed_lock_is_free_at_the_next_step(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    lock = path >> exclusive(wait=False)

    def again(_: object) -> Effect[None, Held | OSError]:
        return probed(path)

    for source in (lock, streamed(lock)):
        assert ((source ^ find_where(bool)) >> again > run) == Ok(None)


def test_a_completed_acquisition_cannot_guard_another_scope(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path)
    previous = path >> exclusive() > run
    assert isinstance(previous, Ok)
    target = tmp_path / "output"
    save = b"unprotected" >> write(bytes) >> target
    with pytest.raises(TypeError, match="locked requires"):
        _ = locked[settled(previous)](save) > run
    assert not target.exists()


def test_two_shared_locks_hold_at_once(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    shared_twice = locked[path >> shared()](path >> shared(wait=False))
    assert isinstance(shared_twice > run, Ok)


def both_shared(path: Path) -> Effect[None, Held | OSError]:
    return locked[path >> shared()](probed(path))


@do
def outer_shared(path: Path) -> Steps[None, Held | OSError]:
    nothing = settled(Ok(None))
    yield from locked[path >> shared()](nothing)
    yield from probed(path)


@pytest.mark.parametrize("inner", [both_shared, outer_shared])
def test_a_shared_lock_keeps_out_an_exclusive_one(
    tmp_path: Path,
    inner: Callable[[Path], Effect[None, Held | OSError]],
) -> None:
    path = lock_file(tmp_path)
    assert (locked[path >> shared()](inner(path)) > run) == Err(Held(path=path))


@pytest.mark.parametrize("ended", [succeeded, failed, interrupted])
def test_a_lock_is_free_once_its_scope_ends(
    tmp_path: Path,
    ended: Ending,
) -> None:
    path = lock_file(tmp_path)

    @do
    def probe_after_release() -> Steps[None, Held | OSError]:
        yield from ended(path).exited()
        yield from probed(path)

    assert (probe_after_release() > run(clock=TestClock())) == Ok(None)


def test_a_waiting_lock_is_taken_once_the_holder_ends(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    start = datetime(2026, 1, 1).astimezone()
    raced = holding(path, seconds=1) & waiting(path)
    match raced > run(clock=TestClock(start=start)):
        case Ok((None, taken)):
            assert (
                timedelta(seconds=1) <= taken - start < timedelta(seconds=1.1)
            )
        case other:
            pytest.fail(f"expected the lock, got {other!r}")


def test_a_lock_in_a_missing_directory_is_not_found(tmp_path: Path) -> None:
    path = lock_file(tmp_path / "missing")
    match probed(path) > run:
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


@final
class Workspace: ...


workspace: Final = capability(Workspace, Path)


@pytest.mark.parametrize(
    ("ending", "expected"),
    [
        (settled(Ok(None)), Ok(None)),
        (settled(Err("broken")), Err("broken")),
        (slept(3600), Err(TimedOut(seconds=1))),
    ],
)
def test_the_workspace_is_removed_before_the_next_step(
    tmp_path: Path,
    ending: Effect[None, str],
    expected: Result[None, str | TimedOut],
) -> None:
    seen = Queue[Path]()

    def check(folder: Path) -> Effect[None, str]:
        assert folder.parent == tmp_path
        assert folder.is_dir()
        seen.put_nowait(folder)
        return ending

    def after(result: Exit[None, object]) -> None:
        assert result == expected
        assert not seen.get_nowait().exists()

    during = workspace.built_by(temp_directory(prefix="check-"))
    work = during(workspace >> check)
    _ = assert_type(work, Effect[None, OSError | str, Environment])

    checked = work.limited(seconds=1).exited() >> after
    environment = {"TMPDIR": str(tmp_path)}
    assert (checked > run(clock=TestClock(), environment=environment)) == Ok(
        None
    )


@final
@record
class Made:
    kind: Literal["directory", "missing"]
    name: str


def made_directory(directory: Path) -> Made:
    kind = "directory" if directory.is_dir() else "missing"
    return Made(kind=kind, name=directory.name)


def test_each_run_creates_a_directory_owned_by_the_caller(
    tmp_path: Path,
) -> None:
    allocate = allocate_directory(prefix="logs-", inside=tmp_path)
    _ = assert_type(allocate, Effect[Path, OSError])
    assert not tuple(tmp_path.iterdir())
    match allocate > run, allocate > run:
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
    match allocate_directory(inside=tmp_path / "missing") > run:
        case Err(FileNotFoundError()):
            pass
        case other:
            pytest.fail(f"expected FileNotFoundError, got {other!r}")


def test_a_temp_directory_is_created_in_the_chosen_parent(
    tmp_path: Path,
) -> None:
    stage = temp_directory(inside=tmp_path)
    _ = assert_type(stage, Effect[Path, OSError, Scope])
    match stage > run(environment={"TMPDIR": str(tmp_path / "missing")}):
        case Ok(path):
            assert path.parent == tmp_path
            assert not path.exists()
        case other:
            pytest.fail(f"expected a directory, got {other!r}")


def test_a_temp_directory_exists_in_its_scope_named_with_its_prefix() -> None:
    match temp_directory(prefix="lane-") >> made_directory > run:
        case Ok(Made(kind="directory", name=name)):
            assert name.startswith("lane-")
        case other:
            pytest.fail(f"expected a directory, got {other!r}")


def test_each_allocation_uses_the_current_runtime_environment(
    tmp_path: Path,
) -> None:
    allocate = allocate_directory(prefix="logs-")
    _ = assert_type(allocate, Effect[Path, OSError, Environment])
    other = tmp_path / "other"
    other.mkdir()
    local = Environment.provides({"TMPDIR": str(other)}).provide(allocate)
    environment = {"TMPDIR": str(tmp_path)}
    match allocate & local > run(environment=environment):
        case Ok((first, second)):
            assert first.parent == tmp_path
            assert second.parent == other
            assert first.is_dir()
            assert second.is_dir()
        case result:
            pytest.fail(f"expected two retained directories, got {result!r}")


def test_a_missing_runtime_temp_parent_reports_the_error(
    tmp_path: Path,
) -> None:
    allocate = temp_directory()
    _ = assert_type(allocate, Effect[Path, OSError, Scope | Environment])
    result = allocate > run(environment={"TMPDIR": str(tmp_path / "missing")})
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)


def test_an_unset_or_empty_tmpdir_uses_the_system_default() -> None:
    stage = temp_directory()
    for environment in ({}, {"TMPDIR": ""}):
        result = stage > run(environment=environment)
        assert isinstance(result, Ok)
        assert result.value.parent == Path(gettempdir())
        assert not result.value.exists()


def test_binary_read_runs_lazily(tmp_path: Path) -> None:
    path = tmp_path / "payload"
    load = path >> read(bytes)
    missing = load > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    payload = bytes((0, 255, 13, 10))
    _ = path.write_bytes(payload)
    assert (load > run) == Ok(payload)


def test_binary_write_runs_against_the_path_at_execution(
    tmp_path: Path,
) -> None:
    path = tmp_path / "missing" / "payload"
    payload = bytes((255, 0))
    save = payload >> write(bytes) >> path
    missing = save > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    path.parent.mkdir()
    assert (save > run) == Ok(None)
    assert (path >> read(bytes) > run) == Ok(payload)


def test_binary_write_truncates_only_when_run(tmp_path: Path) -> None:
    path = tmp_path / "payload"
    _ = path.write_bytes(b"old")
    empty = b"" >> write(bytes) >> path
    assert path.read_bytes() == b"old"
    assert (empty > run) == Ok(None)
    assert path.read_bytes() == b""


def test_append_creates_and_retains_existing_bytes(tmp_path: Path) -> None:
    path = tmp_path / "log"
    append = b"\xff" >> write(bytes, mode="append") >> path
    assert not path.exists()
    assert (append > run) == Ok(None)
    assert (append > run) == Ok(None)
    assert path.read_bytes() == b"\xff\xff"


def test_replace_publishes_a_new_inode_with_existing_permissions(
    tmp_path: Path,
) -> None:
    path = tmp_path / "cache"
    replace = b"new" >> write(bytes, mode="replace") >> path
    assert not path.exists()
    assert (b"old" >> write(bytes, mode="replace") >> path > run) == Ok(None)
    assert path.stat().st_mode & 0o077 == 0
    path.chmod(0o640)
    with path.open("rb") as previous:
        assert (replace > run) == Ok(None)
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
    assert (b"new" >> write(bytes, mode="replace") >> path > run) == Ok(None)
    assert not path.is_symlink()
    assert path.read_bytes() == b"new"
    assert original.read_bytes() == b""


def test_create_preserves_the_first_complete_payload(tmp_path: Path) -> None:
    path = tmp_path / "marker"

    def attempt(payload: bytes) -> tuple[bytes, Result[None, OSError]]:
        create = payload >> write(bytes, mode="exclusive") >> path
        return payload, create > run(core_limit=1)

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
    mode: WriteMode,
    tmp_path: Path,
) -> None:
    result = (
        b"" >> write(bytes, mode=mode) >> tmp_path / "missing" / "data" > run
    )
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)


def size_limited_write(path: Path, mode: WriteMode) -> int | None:
    previous_signal = signal(SIGXFSZ, SIG_IGN)
    soft_limit, hard_limit = getrlimit(RLIMIT_FSIZE)
    try:
        setrlimit(RLIMIT_FSIZE, (3, hard_limit))
        result = b"123456" >> write(bytes, mode=mode) >> path > run(
            core_limit=1
        )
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
    result = b"new" >> write(bytes, mode="replace") >> target > run
    assert isinstance(result, Err)
    assert isinstance(result.error, IsADirectoryError)
    assert tuple(tmp_path.iterdir()) == (target,)
    assert child.read_bytes() == b"old"


def test_the_export_binds_each_source_and_destination_independently(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first.toml"
    second = tmp_path / "second.toml"
    left = tmp_path / "left.json"
    right = tmp_path / "right.json"
    _ = assert_type(
        export_config,
        PipelineWriter[Path, Path, Held | OSError | Malformed],
    )
    copy_left = first >> export_config >> left
    copy_right = second >> export_config >> right
    _ = assert_type(copy_left, Effect[None, Held | OSError | Malformed])
    assert not tuple(tmp_path.iterdir())
    _ = first.write_text('name = "first"')
    _ = second.write_text('name = "second"')
    assert (copy_left & copy_right > run(core_limit=1)) == Ok((None, None))
    decoded = read(Json(Config))
    _ = assert_type(decoded, Pipeline[Path, Config, OSError | Malformed])
    assert (left >> decoded > run) == Ok(Config(name="first"))
    assert (right >> decoded > run) == Ok(Config(name="second"))
    _ = first.write_text('name = "changed"')
    assert (copy_left > run) == Ok(None)
    assert (left >> decoded > run) == Ok(Config(name="changed"))
    assert (right >> decoded > run) == Ok(Config(name="second"))


def test_each_execution_of_a_bound_export_gets_all_its_retries(
    tmp_path: Path,
) -> None:
    clock = TestClock()
    source = tmp_path / "missing.toml"
    target = tmp_path / "tool.json"
    work = source >> export_config >> target
    for _ in range(2):
        start = clock.now()
        result = work > run(clock=clock, core_limit=1)
        assert result.failing_as(type) == Err(FileNotFoundError)
        assert clock.now() - start == timedelta(milliseconds=6)
    assert not target.exists()


def test_the_reader_retries_a_busy_lock_then_a_missing_config(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tool.toml"
    gate = path.with_suffix(".lock")
    owner = holding(gate, seconds=0.002)
    writer = delayed(
        0.005,
        locked[gate >> exclusive(wait=False)](
            'name = "lane"' >> write(str, mode="replace") >> path
        ),
    )
    target = tmp_path / "tool.json"
    reader = delayed(0.001, path >> export_config >> target)
    clock = TestClock()
    start = clock.now()
    found = (owner & writer) & reader > run(clock=clock, core_limit=1)
    assert found == Ok(((None, None), None))
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="lane"))
    assert clock.now() - start == timedelta(milliseconds=7)
    assert (probed(gate) > run(core_limit=1)) == Ok(None)


def test_a_lock_pipeline_can_follow_a_link_and_keep_the_input_path(
    tmp_path: Path,
) -> None:
    actual = tmp_path / "settings.toml"
    alias = tmp_path / "active.toml"
    gate = actual.with_suffix(".lock")
    alias.symlink_to(actual)
    _ = actual.write_bytes(b"name = 3")
    settings = read(Toml(Config))
    load = alias >> locked[
        resolved_path >> with_suffix(".lock") >> shared(wait=False)
    ](settings)
    _ = assert_type(load, Effect[Config, Held | OSError | Malformed])
    assert not gate.exists()
    assert (locked[gate >> exclusive()](load) > run(core_limit=1)) == Err(
        Held(path=gate)
    )
    refused = load > run(core_limit=1)
    assert isinstance(refused, Err)
    assert isinstance(refused.error, Malformed)
    assert refused.error.message.startswith(str(alias))
    assert not alias.with_suffix(".lock").exists()


def test_a_malformed_config_does_not_consume_a_retry(tmp_path: Path) -> None:
    path = tmp_path / "tool.toml"
    _ = path.write_bytes(b"name = 3")
    target = tmp_path / "tool.json"
    _ = target.write_bytes(b"previous")
    clock = TestClock()
    start = clock.now()
    found = path >> export_config >> target > run(clock=clock, core_limit=1)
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
    reader = delayed(0.001, path >> export_config >> tmp_path / "tool.json")
    clock = TestClock()
    start = clock.now()
    found = owner & reader > run(clock=clock, core_limit=1)
    assert found.failing_as(type) == Err(FileNotFoundError)
    assert clock.now() - start == timedelta(milliseconds=7)


def test_a_missing_output_directory_does_not_retry_the_read(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tool.toml"
    _ = path.write_bytes(b'name = "lane"')
    clock = TestClock()
    start = clock.now()
    found = path >> export_config >> tmp_path / "absent" / "tool.json" > run(
        clock=clock, core_limit=1
    )
    assert found.failing_as(type) == Err(FileNotFoundError)
    assert clock.now() == start


def test_text_files_preserve_newlines_and_report_the_first_invalid_byte(
    tmp_path: Path,
) -> None:
    file = tmp_path / "mixed"
    text = "a\r\nb\nc\rå"
    save = text >> write(str, mode="exclusive") >> file
    _ = assert_type(save, Effect[None, OSError | Malformed])
    assert not file.exists()
    assert (save > run) == Ok(None)
    assert (file >> read(str) > run) == Ok(text)
    assert (file >> read(bytes) > run) == Ok(b"a\r\nb\nc\r\xc3\xa5")
    assert (b"\xff" >> write(bytes, mode="append") >> file > run) == Ok(None)
    error = Err(Malformed(message=f"{file}: Invalid UTF-8 at byte 9"))
    assert (file >> read(str) > run) == error
    assert (file >> read(Json(Config)) > run) == error


@pytest.mark.parametrize("mode", ["truncate", "exclusive", "replace", "append"])
def test_text_encoding_fails_before_publication(
    tmp_path: Path,
    mode: WriteMode,
) -> None:
    target = tmp_path / "document"
    _ = target.write_bytes(b"unchanged")
    result = "å\ud800" >> write(str, mode=mode) >> target > run
    assert result == Err(
        Malformed(message=f"{target}: Invalid UTF-8 at character 1")
    )
    assert target.read_bytes() == b"unchanged"


def test_a_table_and_a_document_can_stop_at_different_steps(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.toml"
    target = tmp_path / "target.json"
    config = Config(name="måne")
    assert (config >> write(Toml(Config)) >> source > run) == Ok(None)
    convert = (
        read(Toml)
        >> decode(Config)
        >> write(Json(Config, tags=Tags.OMITTED), mode="replace")
    )
    _ = assert_type(convert, PipelineWriter[Path, Path, Malformed | OSError])
    assert (source >> convert >> target > run) == Ok(None)
    assert (target >> read(Json) > run) == Ok({"name": "måne"})
    assert (target >> read(Json(Config)) > run) == Ok(config)
    assert (
        target >> read(str) >> decode(Json(Config)) >> encode(Toml(Config))
        > run
    ) == Ok('name = "måne"\n')


def test_a_failed_conversion_preserves_the_destination_and_names_it(
    tmp_path: Path,
) -> None:
    target = tmp_path / "target.toml"
    _ = target.write_bytes(b"previous")
    save = write(Toml(FrozenList[int]), mode="replace")
    _ = assert_type(
        save, PipelineWriter[FrozenList[int], Path, OSError | Malformed]
    )
    assert (Ok(FrozenList(1)) >> save >> target > run) == Err(
        Malformed(message=f"{target}: Invalid TOML value in FrozenList")
    )
    assert target.read_bytes() == b"previous"


def test_text_steps_compose_with_a_stream_of_paths(tmp_path: Path) -> None:
    source = tmp_path / "row"
    target = tmp_path / "rows"
    _ = source.write_text("å\n")
    append = read(str) >> write(str, mode="append")
    writes = (source, source) >> append >> target
    _ = assert_type(writes, Stream[None, OSError | Malformed])
    assert (writes ^ FrozenList > run) == Ok(FrozenList(None, None))
    assert target.read_text() == "å\nå\n"


def test_a_toml_file_reads_into_its_schema(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    _ = path.write_text('name = "lane"')
    assert (path >> read(Toml(Config)) > run) == Ok(Config(name="lane"))


def test_a_toml_file_refusal_starts_with_its_path(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    _ = path.write_text("name = 3")
    refused = "Invalid TOML for Config: name: expected a valid string"
    assert (path >> read(Toml(Config)) > run) == Err(
        Malformed(message=f"{path}: {refused}")
    )


def test_a_missing_toml_file_is_not_found(tmp_path: Path) -> None:
    match tmp_path / "absent.toml" >> read(Toml(Config)) > run:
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
    done: Callable[[], bool],
    fork: Fork[None, object],
) -> Result[None, Never]:
    for _ in range(100_000):
        if done():
            return await fork.interrupted()
        await sleep(0)
    pytest.fail("the acquisition never reached the OS")


def cancelled_at_the_gate[R = Never](
    acquired: Effect[object, object, Scope | R],
    *,
    done: Callable[[], bool],
) -> Effect[None, Never, R]:
    @do
    def stay() -> Steps[None, object, Scope | R]:
        yield from acquired
        yield from slept(3600)

    waiting = _subscription.effect_scope(stay()).forked()
    return _subscription.effect_scope(
        waiting >> partial(interrupted_once, done)
    )


def test_a_failed_probe_closes_its_descriptor_before_its_scope_closes(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path).resolve()

    @do
    def count_while_locked() -> Steps[int, Never, Scope]:
        _ = yield from (path >> exclusive(wait=False) | Ok(None))
        return count_opened_at(path)

    flow = locked[path >> exclusive()](count_while_locked())
    assert (flow > run) == Ok(1)


def test_a_temp_directory_made_after_its_waiter_left_is_removed() -> None:
    prefix = f"std-gate-{getpid()}-"
    flow = cancelled_at_the_gate(
        temp_directory(prefix=prefix), done=partial(made_with, prefix)
    )
    assert (flow > run, made_with(prefix)) == (Ok(None), False)


def test_a_lock_file_opened_after_its_waiter_left_is_closed(
    tmp_path: Path,
) -> None:
    path = lock_file(tmp_path).resolve()
    flow = cancelled_at_the_gate(path >> exclusive(), done=path.exists)
    assert (flow > run, opened_at(path)) == (Ok(None), False)


def test_file_sizes_deliver_each_size_and_report_a_missing_path(
    tmp_path: Path,
) -> None:
    short = tmp_path / "short"
    long = tmp_path / "long"
    _ = long.write_bytes(b"long")
    _ = short.write_bytes(b"x")
    sizes = (long, short) >> file_size
    _ = assert_type(sizes, Stream[int, OSError])
    assert (sizes ^ FrozenList > run) == Ok(FrozenList(4, 1))
    missing = tmp_path / "missing"
    result = streamed((short, missing)) >> file_size ^ FrozenList > run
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
    assert (regular >> file_kind > run) == Ok(FileKind.REGULAR)
    assert (link >> file_kind > run) == Ok(FileKind.DIRECTORY)
    assert (fifo >> file_kind > run) == Ok(FileKind.OTHER)


def test_file_kind_keeps_lookup_errors(tmp_path: Path) -> None:
    link = tmp_path / "dangling"
    link.symlink_to(tmp_path / "absent")
    missing = link >> file_kind > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    regular = tmp_path / "file"
    regular.touch()
    blocked = regular / "nested" >> file_kind > run
    assert isinstance(blocked, Err)
    assert isinstance(blocked.error, NotADirectoryError)
