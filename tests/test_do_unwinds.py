from asyncio import sleep
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Final, Never

import pytest

from std import blocking
from std.effect import Effect, Steps, TimedOut, do, effect
from std.result import Err, Ok, Result
from std.runtime import run

type Note = Callable[[str], None]


MISSING: Final = "missing"


def missing() -> int:
    raise KeyError(MISSING)


@effect
async def slept(seconds: float) -> Result[None, Never]:
    return await sleep(seconds, Ok(None))


@effect
async def refused() -> Result[int, str]:
    return await sleep(0, Err("refused"))


@contextmanager
def held(note: Note) -> Generator[None]:
    try:
        yield
    except KeyError:
        note("released after KeyError")
        raise
    else:
        note("released")


@do
def guarded(work: Effect[int, str], *, note: Note) -> Steps[int, str]:
    try:
        count = yield from work
        return count
    finally:
        note("finally")


@do
def holding(note: Note) -> Steps[int, Never]:
    with held(note):
        count = yield from blocking.call(missing)
        return count


@do
def swallowing(note: Note) -> Steps[int, Never]:
    try:
        count = yield from blocking.call(missing)
        return count
    except KeyError:
        note("caught")
        return 0


@do
def retrying(note: Note) -> Steps[int, Never]:
    try:
        count = yield from blocking.call(missing)
        return count
    except KeyError:
        note("caught")
        count = yield from blocking.call(int)
        return count


@do
def waiting(note: Note) -> Steps[None, Never]:
    try:
        yield from slept(3600)
    finally:
        note("finally")


def test_a_raising_step_unwinds_the_body_before_the_caller() -> None:
    events = list[str]()
    with pytest.raises(KeyError, match="missing"):
        _ = guarded(blocking.call(missing), note=events.append) > run
    events.append("caller")
    assert events == ["finally", "caller"]


def test_a_with_block_in_the_body_sees_what_the_step_raised() -> None:
    events = list[str]()
    with pytest.raises(KeyError, match="missing"):
        _ = holding(events.append) > run
    assert events == ["released after KeyError"]


def test_the_body_cannot_take_over_what_a_step_raised() -> None:
    events = list[str]()
    with pytest.raises(KeyError, match="missing"):
        _ = swallowing(events.append) > run
    with pytest.raises(KeyError, match="missing"):
        _ = retrying(events.append) > run
    assert events == ["caught", "caught"]


def test_a_failing_step_still_ends_the_body_with_its_error() -> None:
    events = list[str]()
    assert (guarded(refused(), note=events.append) > run) == Err("refused")
    assert events == ["finally"]


def test_a_cancelled_body_unwinds_before_its_result_is_known() -> None:
    events = list[str]()
    result = waiting(events.append).limited(seconds=0.01) > run
    events.append("returned")
    assert result == Err(TimedOut(seconds=0.01))
    assert events == ["finally", "returned"]
