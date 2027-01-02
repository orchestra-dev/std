from asyncio import sleep
from pathlib import Path
from typing import Final, Never, assert_type

from std.collections import FrozenList
from std.effect import Clock, Effect, effect
from std.files import read
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import Timed, step, streamed, timed

PAUSE: Final = 90.0


@effect
async def slow(text: str) -> Result[str, Never]:
    shouted = text.upper()
    return await sleep(PAUSE, Ok(shouted))


@step
def doubled(value: int) -> int:
    return value * 2


def test_timed_keeps_the_seconds_a_step_took_beside_its_value() -> None:
    work = "text" >> timed(slow)
    _ = assert_type(work, Effect[Timed[str], Never, Clock])
    found = work > run(clock=TestClock())
    assert found == Ok(Timed(value="TEXT", seconds=PAUSE))


def test_timed_times_a_whole_pipeline_and_a_pure_step() -> None:
    found = 3 >> timed(doubled >> doubled) > run(clock=TestClock())
    assert found == Ok(Timed(value=12, seconds=0.0))


def test_a_failing_step_gives_its_error_and_no_time(tmp_path: Path) -> None:
    found = tmp_path / "absent" >> timed(read(bytes)) > run
    assert isinstance(found, Err)
    assert isinstance(found.error, FileNotFoundError)


def test_timed_times_each_item_of_a_stream() -> None:
    work = streamed(("a", "b")) >> timed(slow) ^ FrozenList
    found = work > run(clock=TestClock())
    assert isinstance(found, Ok)
    assert [item.value for item in found.value] == ["A", "B"]
    assert {item.seconds for item in found.value} == {PAUSE}
