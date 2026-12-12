from asyncio import sleep
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final, Never, final

import pytest

import std.result
from std.effect import Clock, ClockPort, Effect, Scope, effect
from std.files import Held, locked, removed, removed_on_failure, temp_directory
from std.record import error
from std.result import Err, Ok, Release, Result
from std.runtime import TestClock, run
from std.stream import scoped

type Ending = Callable[[Path], Effect[object, object]]


@effect
async def slept(seconds: float) -> Result[None, Never]:
    return await sleep(seconds, Ok(None))


def now(clock: ClockPort) -> datetime:
    return clock.now()


def probed(path: Path) -> Effect[None, Held | OSError]:
    return scoped(locked(path, wait=False))


def succeeded(path: Path) -> Effect[None, Held | OSError]:
    return scoped(locked(path))


def failed(path: Path) -> Effect[None, Held | OSError | str]:
    return scoped(locked(path) >> Err("broken"))


def interrupted(path: Path) -> Effect[None, object]:
    return scoped(locked(path) >> slept(3600)).limited(seconds=1)


def holding(path: Path, *, seconds: float) -> Effect[None, Held | OSError]:
    return scoped(locked(path) >> slept(seconds))


def waiting(path: Path) -> Effect[datetime, Held | OSError, Clock]:
    return slept(0.5) >> scoped(locked(path)) >> Clock.need() >> now


def outside_shared(
    path: Path, *, inner: Callable[[Path], Effect[None, Held | OSError, Scope]]
) -> Effect[None, Held | OSError]:
    return scoped(locked(path, shared=True) >> scoped(inner(path)))


def lock_file(directory: Path) -> Path:
    return directory / "work.lock"


def test_a_held_lock_is_not_taken_without_waiting(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    assert run(scoped(locked(path) >> probed(path))) == Err(Held(path=path))


def test_two_shared_locks_hold_at_once(tmp_path: Path) -> None:
    path = lock_file(tmp_path)
    shared_twice = locked(path, shared=True) >> locked(
        path, shared=True, wait=False
    )
    assert run(scoped(shared_twice)) == Ok(None)


def both_shared(path: Path) -> Effect[None, Held | OSError, Scope]:
    return locked(path, shared=True) >> probed(path)


def outer_shared(path: Path) -> Effect[None, Held | OSError, Scope]:
    return scoped(locked(path, shared=True)) >> probed(path)


@pytest.mark.parametrize("inner", [both_shared, outer_shared])
def test_a_shared_lock_keeps_out_an_exclusive_one(
    tmp_path: Path, inner: Callable[[Path], Effect[None, Held | OSError, Scope]]
) -> None:
    path = lock_file(tmp_path)
    assert run(outside_shared(path, inner=inner)) == Err(Held(path=path))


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


type Released = Release[Path, Path, Path]


def kept(directory: Path) -> Result[Path, Path]:
    (directory / "made").touch()
    return Ok(directory)


def dropped(directory: Path) -> Result[Path, Path]:
    (directory / "made").touch()
    return Err(directory)


def directory_of(found: Result[Path, OSError | Path]) -> Path:
    match found.merged():
        case Ok(Path() as directory):
            return directory
        case other:
            pytest.fail(f"expected a directory, got {other!r}")


ENDINGS: Final = [
    (removed, kept, False),
    (removed, dropped, False),
    (removed_on_failure, kept, True),
    (removed_on_failure, dropped, False),
]


@pytest.mark.parametrize(("release", "body", "remains"), ENDINGS)
def test_a_temp_directory_remains_only_as_its_release_decides(
    release: Released,
    body: Callable[[Path], Result[Path, Path]],
    *,
    remains: bool,
) -> None:
    found = std.result.scoped(temp_directory(), body=body, release=release)
    directory = directory_of(found)
    remained = directory.exists()
    removed(directory, ending=found)
    assert remained == remains


@final
@error
class CrashedError(Exception):
    directory: Path


def crashed(directory: Path) -> Result[Path, Path]:
    raise CrashedError(directory=directory)


@pytest.mark.parametrize("release", [removed, removed_on_failure])
def test_a_temp_directory_is_removed_when_its_body_raises(
    release: Released,
) -> None:
    with pytest.raises(CrashedError) as raised_by:
        _ = std.result.scoped(temp_directory(), body=crashed, release=release)
    assert not raised_by.value.directory.exists()


def test_a_temp_directory_is_named_with_its_prefix() -> None:
    found = std.result.scoped(
        temp_directory(prefix="lane-"), body=kept, release=removed
    )
    assert directory_of(found).name.startswith("lane-")
