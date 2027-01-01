from contextvars import ContextVar
from typing import Final, assert_type

from std import blocking
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect
from std.result import Err, Ok, Result
from std.runtime import run

_marked: Final[ContextVar[str]] = ContextVar("marked", default="unmarked")


@blocking.step
def marking(text: str, *, mark: str = "marked") -> str:
    _ = _marked.set(mark)
    return text


@blocking.step
def with_mark(text: str) -> str:
    return f"{text}:{_marked.get()}"


@blocking.step(catching=ValueError)
def whole(text: str) -> int:
    return int(text)


@blocking.step
def small(number: int, *, limit: int = 10) -> Result[int, str]:
    return Ok(number) if number < limit else Err("large")


def unchanged(text: str) -> str:
    return text


def test_consecutive_blocking_steps_share_one_worker_trip() -> None:
    work = "a" >> marking >> with_mark
    _ = assert_type(work, Effect[str])
    assert (work > run) == Ok("a:marked")


def test_a_configured_blocking_step_shares_the_trip() -> None:
    assert ("a" >> marking(mark="set") >> with_mark > run) == Ok("a:set")


def test_a_composed_pipeline_of_blocking_steps_shares_the_trip() -> None:
    both = marking >> with_mark
    assert ("a" >> both > run) == Ok("a:marked")
    assert (Ok("b") >> both > run) == Ok("b:marked")


def test_a_step_between_blocking_steps_ends_the_trip() -> None:
    work = "a" >> marking >> unchanged >> with_mark
    assert (work > run) == Ok("a:unmarked")


def test_a_failure_in_a_shared_trip_skips_the_steps_after_it() -> None:
    work = "x" >> whole >> small
    _ = assert_type(work, Effect[int, ValueError | str])
    failed = work > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)
    assert ("12" >> whole >> small > run) == Err("large")
    assert ("12" >> whole >> small(limit=20) > run) == Ok(12)


def test_each_stream_item_shares_one_trip_for_its_blocking_steps() -> None:
    rows = ("a", "b") >> marking >> with_mark
    assert (rows ^ collect() > run) == Ok(FrozenList(("a:marked", "b:marked")))
