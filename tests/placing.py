from asyncio import sleep
from collections.abc import Callable, Sequence
from functools import partial
from operator import ne
from os import getpid, kill
from pathlib import Path
from sys import argv, monitoring, setprofile, settrace, stdout
from tracemalloc import Filter, start, stop, take_snapshot
from typing import Final, Never

from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import collect
from std.decode import encoded_json
from std.effect import (
    Effect,
    Exit,
    Random,
    Steps,
    TimedOut,
    collected,
    do,
    each,
    effect,
    race,
    settled,
)
from std.result import Err, Ok, Result
from std.runtime import TestClock, reserved_cores, run
from std.schedule import Spaced, Times
from std.stream import scoped, streamed
from tests.lost_steps import killed_until_ended
from tests.moved_steps import (
    WORK,
    Pid,
    Place,
    Replaced,
    Working,
    logged,
    moving,
    nested,
    raised,
    reported_err,
    reported_ok,
    staying,
    where,
    where_and_worked,
    where_quickly,
    worked,
    worker_pid,
)

WARMING: Final = Spaced(seconds=0.01) & Times(count=3000)
WATCHING: Final = Spaced(seconds=0) & Times(count=100_000)
SLOW_WORK: Final = WORK * 9
BUSY_WORK: Final = WORK * 40
QUEUED: Final = 5
CLOSURES: Final = 10_000
PLACEMENT: Final = "*/std/_placement.py"


@do
def twice[T, E](flow: Effect[T, E]) -> Steps[Exit[T, E], Never]:
    _ = yield from flow.exited()
    return (yield from flow.exited())


def moved(found: Place) -> bool:
    return found is Place.MOVED


@do
def warmed[T, E](
    flow: Effect[T, E, Random], *, main: int
) -> Steps[T, E, Random]:
    _ = yield from (settled(Ok(main)) >> where).repeated(WARMING, until=moved)
    return (yield from flow)


def where_in_main(main: int) -> Place:
    _ = worked(WORK)
    return where_quickly(main)


def where_given(_: object, *, main: int) -> Place:
    return where(main)


@do
def crossing_after_one_that_cannot(main: int) -> Steps[Place, Never]:
    step = partial(where_given, main=main)
    _ = yield from (settled(Ok(n for n in range(1))) >> step).exited()
    return (yield from settled(Ok(main)) >> step)


@do
def warmed_unpicklable(main: int) -> Steps[Place, Never]:
    step = partial(where_given, main=main)
    _ = yield from settled(Ok(main)) >> step
    return (yield from settled(Ok(n for n in range(1))) >> step)


def where_sized(size: int, *, main: int) -> Result[Place, Never]:
    _ = worked(size)
    return Ok(where_quickly(main))


def flows(main: int) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    return FrozenOrderedDict((
        *moving(main).items(),
        *staying(main).items(),
        (
            "unannotated",
            settled(Ok(Pid.OF_THE_CALLER)) >> Working(size=0).__delattr__,
        ),
        ("ok record", start >> reported_ok),
        ("err record", start >> reported_err),
        ("raised", start >> raised),
        ("defined in the main module", start >> where_in_main),
        ("nested run", start >> nested),
        ("value that can't cross", warmed_unpicklable(main)),
        (
            "value that crosses after one that can't",
            crossing_after_one_that_cannot(main),
        ),
        (
            "stream mapping",
            (streamed(FrozenList((main, main))) >> where ^ collect()),
        ),
    ))


def gone(pid: int) -> bool:
    try:
        kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def worker_gone(main: int) -> bool:
    match run(warmed(twice(settled(Ok(main)) >> worker_pid), main=main)):
        case Ok(Ok(pid)):
            return gone(pid)
        case _:
            return False


@effect
async def killed(pid: int) -> Result[int, Never]:
    killed_until_ended(frozenset((pid,)))
    return await sleep(0, Ok(pid))


@do
def after_killing_an_idle_worker(main: int) -> Steps[Replaced, Never, Random]:
    start = settled(Ok(main))
    pid = yield from (start >> worker_pid).repeated(
        WARMING, until=partial(ne, main)
    )
    _ = yield from killed(pid)
    following = yield from start >> where
    later = yield from (start >> where).repeated(WARMING, until=moved)
    return Replaced(following=following, later=later, killed_gone=gone(pid))


def replaced_after_killing(main: int) -> str:
    found = run(after_killing_an_idle_worker(main), core_limit=2)
    encoded = encoded_json(found.value, schema=Replaced)
    assert isinstance(encoded, Ok)
    return encoded.value


def slots_left_beside_a_pool(*, core_limit: int | None) -> Result[int, Never]:
    return run(
        warmed(scoped(reserved_cores()), main=getpid()), core_limit=core_limit
    )


def first_batch(main: int) -> Result[FrozenList[tuple[Place, int]], Never]:
    return run(settled(Ok((main,) * 4)) >> each(where_and_worked))


def where_busily(main: int) -> Result[Place, Never]:
    _ = worked(BUSY_WORK)
    return Ok(where_quickly(main))


def waited_for_a_busy_worker(main: int) -> Result[FrozenList[Place], Never]:
    flow = settled(Ok((main,) * QUEUED)) >> each(where_busily)
    return run(warmed(flow, main=main), core_limit=2)


def holds_a_lock(pid: int) -> bool:
    locks = Path("/proc/locks").read_text(encoding="ascii").splitlines()
    return any(str(pid) in line.split() for line in locks)


@effect
async def lock_checked(main: int) -> Result[bool, Never]:
    return await sleep(0, Ok(holds_a_lock(main)))


def failed_once_a_core_is_held(main: int) -> Effect[Never, str, Random]:
    held = lock_checked(main).repeated(WATCHING, until=bool)
    return held >> Err("a core is held")


@do
def after_a_cancelled_start(
    main: int,
) -> Steps[tuple[Place, int], Never, Random]:
    start = settled(Ok(main))
    starting = collected((start >> where, failed_once_a_core_is_held(main)))
    _ = yield from starting.exited()
    later = yield from (start >> where).repeated(WARMING, until=moved)
    free = yield from scoped(reserved_cores())
    return later, free


def slow_after_a_fast_run(main: int) -> Result[FrozenList[Place], Never]:
    step = partial(where_sized, main=main)
    _ = run(settled(Ok((1,) * 4)) >> each(step, at_once=1))
    slow = settled(Ok((WORK,) * 3)) >> each(step, at_once=1)
    return run(warmed(slow, main=main))


def where_beside(main: int, *, beside: object) -> Place:
    _ = beside
    return where(main)


@do
def unpicklable_beside_a_busy_worker(main: int) -> Steps[Place | int, Never]:
    start = settled(Ok(main))
    step = partial(where_beside, beside=(number for number in range(1)))
    _ = yield from settled(Ok(WORK)) >> worked
    _ = yield from start >> step
    _ = yield from start >> step
    return (yield from race(settled(Ok(BUSY_WORK)) >> worked, start >> step))


def raced_beside_a_busy_worker(main: int) -> Result[Place | int, Never]:
    flow = unpicklable_beside_a_busy_worker(main)
    return run(warmed(flow, main=main), core_limit=2)


def slow_step_under_test_clock(
    *, core_limit: int | None
) -> Result[Exit[int, TimedOut], Never]:
    flow = (settled(Ok(SLOW_WORK)) >> worked).limited(seconds=0.1)
    return run(twice(flow), clock=TestClock(), core_limit=core_limit)


def adding(number: int) -> Callable[[int], int]:
    def added(given: int) -> int:
        return given + number

    return added


def added_one(given: int) -> int:
    return given + 1


def bytes_held(steps: Sequence[Callable[[int], int]]) -> int:
    flows = FrozenList(
        settled(Ok(number)) >> step for number, step in enumerate(steps)
    )
    start()
    try:
        found = run(collected(flows, at_once=1))
        held = take_snapshot().filter_traces((
            Filter(inclusive=True, filename_pattern=PLACEMENT),
        ))
    finally:
        stop()
    assert isinstance(found, Ok)
    return sum(trace.size for trace in held.traces)


def limited_under_test_clock(main: int) -> Result[Exit[Place, object], Never]:
    flow = (settled(Ok(main)) >> where).limited(seconds=1)
    return run(warmed(twice(flow), main=main), clock=TestClock())


def labelled(found: Exit[object, object], *, name: str) -> tuple[str, str]:
    return name, repr(found)


def placement_report() -> str:
    main = getpid()
    batch = first_batch(main)
    ran = run(
        warmed(
            collected(
                (
                    twice(flow) >> partial(labelled, name=name)
                    for name, flow in flows(main).items()
                ),
                at_once=1,
            ),
            main=main,
        )
    )
    limited = run(twice(settled(Ok(main)) >> where), core_limit=1)
    found = FrozenOrderedDict(ran.value) | FrozenOrderedDict((
        ("worker gone", repr(worker_gone(main))),
        ("main", str(main)),
        ("each over slow inputs", repr(batch)),
        ("core limit 1", repr(limited)),
        ("limited under TestClock", repr(limited_under_test_clock(main))),
        ("killed idle worker", replaced_after_killing(main)),
        ("waited for a busy worker", repr(waited_for_a_busy_worker(main))),
        (
            "after a cancelled start",
            repr(run(after_a_cancelled_start(main), core_limit=2)),
        ),
        ("slow after a fast run", repr(slow_after_a_fast_run(main))),
        (
            "unpicklable beside a busy worker",
            repr(raced_beside_a_busy_worker(main)),
        ),
        (
            "slow step under TestClock",
            repr(slow_step_under_test_clock(core_limit=None)),
        ),
        (
            "slow step under TestClock in place",
            repr(slow_step_under_test_clock(core_limit=1)),
        ),
        (
            "bytes held for closures",
            str(bytes_held(FrozenList(adding(n) for n in range(CLOSURES)))),
        ),
        (
            "bytes held for wrapped closures",
            str(
                bytes_held(
                    FrozenList(logged(added_one) for _ in range(CLOSURES))
                )
            ),
        ),
        (
            "slots left beside core limit 2",
            repr(slots_left_beside_a_pool(core_limit=2)),
        ),
        (
            "slots left beside the default",
            repr(slots_left_beside_a_pool(core_limit=None)),
        ),
    ))
    encoded = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(encoded, Ok)
    return encoded.value


def ignore_event(*_: object) -> None:
    return None


def observation_report(mode: str) -> str:
    match mode:
        case "profile":
            setprofile(ignore_event)
        case "trace":
            settrace(ignore_event)
        case "monitoring":
            tool = monitoring.COVERAGE_ID
            monitoring.use_tool_id(tool, "placement test")
            _ = monitoring.register_callback(
                tool, monitoring.events.LINE, ignore_event
            )
            monitoring.set_events(tool, monitoring.events.LINE)
        case _:
            pass
    flow = settled(Ok(getpid())) >> where
    return repr(run(twice(flow), core_limit=2))


if __name__ == "__main__":
    match argv:
        case [_, mode]:
            _ = stdout.write(observation_report(mode))
        case _:
            _ = stdout.write(placement_report())
