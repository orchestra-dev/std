from asyncio import Event, sleep
from sys import argv, stdout
from typing import Never, final

from std import _subscription
from std.collections import FrozenList
from std.effect import Effect, Scope, Steps, TimedOut, collected, do, effect
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import TestClock, reserved_cores, run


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
    return (yield from _subscription.effect_scope(reserved_cores()))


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
        return (yield from reserved_cores(at_most=4, wait=True))

    holding = _subscription.effect_scope(hold())
    waiting = _subscription.effect_scope(wait())
    return (yield from (holding & waiting).limited(seconds=1))


@do
def blocked_waiter() -> Steps[int, TimedOut, Scope]:
    _ = yield from reserved_cores()
    return (
        yield from reserved_cores(at_most=1, wait=True).limited(seconds=0.2)
    )


@do
def after_waiter_cancelled() -> Steps[tuple[TimedOut | int, int], TimedOut]:
    expired = yield from _subscription.effect_scope(blocked_waiter()).merged()
    available = yield from _subscription.effect_scope(
        reserved_cores(wait=True)
    ).limited(seconds=1)
    return expired, available


def scenario_named(name: str) -> Effect[object, object]:
    match name:
        case "any-slot":
            return _subscription.effect_scope(any_slot())
        case "cancelled-waiter":
            return after_waiter_cancelled()
        case "two-leases":
            return _subscription.effect_scope(two_leases())
        case "reservation-defect":
            return _subscription.effect_scope(
                reserved_cores(at_most=1)
            ).exited()
        case "after-failure-and-cancel":
            return after_failure_and_cancel()
        case _:
            return _subscription.effect_scope(all_held())


if __name__ == "__main__":
    _, scenario = argv
    _ = stdout.write(repr(run(scenario_named(scenario), clock=TestClock())))
