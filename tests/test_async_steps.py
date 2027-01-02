from asyncio import sleep
from collections.abc import AsyncGenerator
from typing import assert_type

from std.collections import FrozenList
from std.effect import Effect, effect
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import step, stream


@step
@effect
async def checked(value: int, *, limit: int = 10) -> Result[int, str]:
    await sleep(0)
    return Ok(value + 1) if value < limit else Err("too large")


@step
@effect
async def raised_to(value: int, *, power: int) -> Result[int, str]:
    await sleep(0)
    return Ok(pow(value, power, 1000))


@step
@stream
async def counted(value: int) -> AsyncGenerator[Result[int, str]]:
    await sleep(0)
    for number in range(value):
        yield Ok(number)


def test_a_step_over_an_async_effect_runs_in_a_pipeline() -> None:
    made = assert_type(Ok(2) >> checked, Effect[int, str])
    assert (made > run) == Ok(3)


def test_a_step_over_an_async_effect_keeps_its_failure() -> None:
    assert (Ok(2) >> checked(limit=1) > run) == Err("too large")


def test_a_step_over_an_async_effect_takes_required_settings() -> None:
    assert (Ok(2) >> raised_to(power=3) > run) == Ok(8)


def test_a_step_over_an_async_generator_gives_a_stream() -> None:
    assert (3 >> counted ^ FrozenList > run) == Ok(FrozenList(0, 1, 2))
