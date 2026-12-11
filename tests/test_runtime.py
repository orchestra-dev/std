from asyncio import sleep
from typing import Never, assert_type

from std.effect import effect
from std.result import Err, Ok, Result
from std.runtime import run

type Counted = Ok[int]
type Parsed = Result[int, str]


@effect
async def counted(text: str) -> Result[int, Never]:
    return await sleep(0, Ok(value=len(text)))


@effect
async def parsed(text: str) -> Result[int, str]:
    if text.isdigit():
        return await sleep(0, Ok(value=int(text)))
    return await sleep(0, Err(error=f"{text} is no number"))


def test_an_effect_that_cannot_fail_gives_its_value() -> None:
    found = run(counted("four"))
    _ = assert_type(found, Counted)
    assert found.value == len("four")


def test_an_effect_that_can_fail_gives_a_result() -> None:
    found = run(parsed("x"))
    _ = assert_type(found, Parsed)
    assert (found, run(parsed("12"))) == (
        Err(error="x is no number"),
        Ok(value=12),
    )
