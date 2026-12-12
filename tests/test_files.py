from asyncio import sleep
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Never

import pytest

from std.effect import Clock, ClockPort, Effect, Scope, effect
from std.files import Held, locked
from std.result import Err, Ok, Result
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
