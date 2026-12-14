from asyncio import sleep
from sys import argv, stdout
from typing import Never, final

from std.collections import FrozenList
from std.effect import Effect, Scope, Steps, collected, do, effect
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import reserved_cores, run
from std.stream import scoped


@final
@record
class AllHeld:
    held: int
    left: int
    squares: FrozenList[int]


@effect
async def waited_forever() -> Result[None, Never]:
    return await sleep(3600, Ok(None))


def squared(number: int) -> int:
    return number * number


@do
def two_leases() -> Steps[tuple[int, int], Never, Scope]:
    first = yield from reserved_cores(at_most=12)
    second = yield from reserved_cores(at_most=12)
    return first, second


@do
def after_failure_and_cancel() -> Steps[int, Never]:
    _ = yield from scoped(reserved_cores() >> Err("broken")) | Ok(None)
    cancelled = scoped(reserved_cores() >> waited_forever())
    _ = yield from cancelled.limited(seconds=0.1) | Ok(None)
    return (yield from scoped(reserved_cores()))


@do
def all_held() -> Steps[AllHeld, Never, Scope]:
    held = yield from reserved_cores()
    left = yield from reserved_cores()
    squares = yield from collected(Ok(number) >> squared for number in range(4))
    return AllHeld(held=held, left=left, squares=squares)


def scenario_named(name: str) -> Effect[object, object]:
    match name:
        case "two-leases":
            return scoped(two_leases())
        case "reservation-defect":
            return scoped(reserved_cores(at_most=1)).exited()
        case "after-failure-and-cancel":
            return after_failure_and_cancel()
        case _:
            return scoped(all_held())


if __name__ == "__main__":
    _, scenario = argv
    _ = stdout.write(repr(run(scenario_named(scenario))))
