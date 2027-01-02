from asyncio import Event, sleep
from collections.abc import Mapping
from sys import argv, executable, stdout
from typing import Final, Never, final

from std import _subscription
from std.capabilities import capability
from std.collections import FrozenList
from std.command import (
    Argv,
    CommandFailed,
    Finished,
    Stops,
    checked,
    executed,
)
from std.effect import (
    Effect,
    Environment,
    Scope,
    Steps,
    TimedOut,
    collected,
    do,
    effect,
)
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import TestClock, reserved_cores, run


@final
@record
class AllHeld:
    held: int
    left: int
    squares: FrozenList[int]


@final
class Jobs: ...


jobs: Final = capability(Jobs, int)


def check(count: int) -> Effect[Finished, CommandFailed | OSError, Environment]:
    script = (
        "import sys\n"
        "from std.runtime import reserved_cores, run\n"
        "print(sys.argv[2], (reserved_cores() > run).value)"
    )
    args = (
        executable,
        "-X",
        "cpu_count=16",
        "-c",
        script,
        "--jobs",
        str(count),
    )
    return Argv.of(*args) >> executed(stops=Stops.GROUP) >> checked


@final
@record
class Capacity:
    first: str
    second: str
    after: int


@do
def successive_checks() -> Steps[
    Capacity, CommandFailed | OSError, Environment | Scope
]:
    reserve = jobs.built_by(reserved_cores(at_most=12, wait=True))
    work = reserve(jobs >> check)
    first = yield from work
    second = yield from work
    available = yield from reserved_cores()
    return Capacity(first=first.stdout, second=second.stdout, after=available)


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
    @do
    def failed() -> Steps[None, str, Scope]:
        yield from reserved_cores()
        yield Err("broken")

    @do
    def waiting() -> Steps[None, Never, Scope]:
        yield from reserved_cores()
        yield from waited_forever()

    _ = yield from _subscription.effect_scope(failed()) | Ok(None)
    cancelled = _subscription.effect_scope(waiting())
    _ = yield from cancelled.limited(seconds=0.1) | Ok(None)
    slots = yield from _subscription.effect_scope(reserved_cores())
    return slots


@do
def all_held() -> Steps[AllHeld, Never, Scope]:
    held = yield from reserved_cores()
    left = yield from reserved_cores()
    squares = yield from collected(Ok(number) >> squared for number in range(4))
    return AllHeld(held=held, left=left, squares=squares)


@effect
async def holding_last_slot(ready: Event) -> Result[None, Never]:
    _ = ready.set()
    return await sleep(0.2, Ok(None))


@effect
async def after_acquisition(ready: Event) -> Result[None, Never]:
    _ = await ready.wait()
    return Ok(None)


@do
def any_slot() -> Steps[tuple[None, int], TimedOut, Scope]:
    _ = yield from reserved_cores(at_most=15)
    ready = Event()

    @do
    def hold() -> Steps[None, Never, Scope]:
        yield from reserved_cores(at_most=1)
        yield from holding_last_slot(ready)

    @do
    def wait() -> Steps[int, Never, Scope]:
        yield from after_acquisition(ready)
        slots = yield from reserved_cores(at_most=4, wait=True)
        return slots

    holding = _subscription.effect_scope(hold())
    waiting = _subscription.effect_scope(wait())
    acquired = yield from (holding & waiting).limited(seconds=1)
    return acquired


@do
def blocked_waiter() -> Steps[int, TimedOut, Scope]:
    _ = yield from reserved_cores()
    slots = yield from reserved_cores(at_most=1, wait=True).limited(seconds=0.2)
    return slots


@do
def after_waiter_cancelled() -> Steps[tuple[TimedOut | int, int], TimedOut]:
    expired = yield from _subscription.effect_scope(blocked_waiter()).merged()
    available = yield from _subscription.effect_scope(
        reserved_cores(wait=True)
    ).limited(seconds=1)
    return expired, available


scenarios: Final[Mapping[str, Effect[object, object, Scope | Environment]]] = {
    "any-slot": any_slot(),
    "cancelled-waiter": after_waiter_cancelled(),
    "two-leases": two_leases(),
    "checks": successive_checks(),
    "reservation-defect": _subscription.effect_scope(
        reserved_cores(at_most=1)
    ).exited(),
    "after-failure-and-cancel": after_failure_and_cancel(),
    "all-held": all_held(),
}


if __name__ == "__main__":
    _, scenario = argv
    selected = scenarios.get(scenario)
    assert selected is not None
    _ = stdout.write(repr(selected > run(clock=TestClock())))
