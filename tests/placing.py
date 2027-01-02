from asyncio import sleep
from functools import partial
from os import getpid, kill
from pathlib import Path
from sys import argv, monitoring, setprofile, settrace, stdout
from tempfile import TemporaryDirectory
from typing import Final, Never

from std import _subscription
from std.capabilities import retry
from std.codec import Json, encode
from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import NoMatch, find_where
from std.effect import (
    Effect,
    Exit,
    Fork,
    Scope,
    Steps,
    TimedOut,
    collected,
    do,
    effect,
    settled,
)
from std.result import Err, Ok, Result
from std.runtime import TestClock, reserved_cores, run
from std.schedule import Spaced, take
from std.stream import each, pipe, step, streamed
from tests.lost_steps import Call, held, journal_entries, killed_until_ended
from tests.moved_steps import (
    WORK,
    Place,
    Replaced,
    nested,
    raised,
    reported_err,
    reported_ok,
    where,
    where_and_worked,
    where_quickly,
    worked,
    worker_pid,
)

wait_for_worker: Final = retry(on=NoMatch)[Spaced(seconds=0.01) >> take(3000)]
wait_for_lock: Final = retry(on=NoMatch)[Spaced(seconds=0) >> take(100_000)]
SLOW_WORK: Final = WORK * 9
BUSY_WORK: Final = WORK * 40
QUEUED: Final = 5


@do
def twice[T, E](flow: Effect[T, E]) -> Steps[Exit[T, E], Never]:
    _ = yield from flow.exited()
    ending = yield from flow.exited()
    return ending


def moved(found: Place) -> bool:
    return found is Place.MOVED


def in_worker(pid: int) -> bool:
    return pid != getpid()


@step
def worker_placement(main: int) -> Effect[Place, NoMatch]:
    return wait_for_worker(main >> pipe >> where ^ find_where(moved))


@step
def worker_process(main: int) -> Effect[int, NoMatch]:
    return wait_for_worker(main >> pipe >> worker_pid ^ find_where(in_worker))


@do
def warmed[T, E](flow: Effect[T, E], *, main: int) -> Steps[T, E | NoMatch]:
    _ = yield from main >> worker_placement
    answer = yield from flow
    return answer


def where_in_main(main: int) -> Place:
    _ = worked(WORK)
    return where_quickly(main)


def where_given(_: object, *, main: int) -> Place:
    return where(main)


@do
def crossing_after_one_that_cannot(main: int) -> Steps[Place, Never]:
    step = partial(where_given, main=main)
    _ = yield from (settled(Ok(n for n in range(1))) >> step).exited()
    place = yield from settled(Ok(main)) >> step
    return place


@do
def warmed_unpicklable(main: int) -> Steps[Place, Never]:
    step = partial(where_given, main=main)
    _ = yield from settled(Ok(main)) >> step
    place = yield from settled(Ok(n for n in range(1))) >> step
    return place


def flows(main: int) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    return FrozenOrderedDict(
        ("returns a plain value", start >> where),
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
            (streamed(FrozenList(main, main)) >> where ^ FrozenList),
        ),
    )


def gone(pid: int) -> bool:
    try:
        kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def worker_gone(main: int) -> bool:
    match warmed(twice(settled(Ok(main)) >> worker_pid), main=main) > run:
        case Ok(Ok(pid)):
            return gone(pid)
        case _:
            return False


@effect
async def killed(pid: int) -> Result[int, Never]:
    assert in_worker(pid)
    killed_until_ended(frozenset((pid,)))
    return await sleep(0, Ok(pid))


@do
def after_killing_an_idle_worker(
    main: int,
) -> Steps[Replaced, NoMatch]:
    pid = yield from main >> worker_process >> killed
    following = yield from Ok(main) >> where
    later = yield from main >> worker_placement
    left = "gone" if gone(pid) else "running"
    return Replaced(following=following, later=later, killed=left)


def replaced_after_killing(main: int) -> str:
    encoded = after_killing_an_idle_worker(main) >> encode(
        Json(Replaced)
    ) > run(core_limit=2)
    assert isinstance(encoded, Ok)
    return encoded.value


def slots_left_beside_a_pool(*, core_limit: int | None) -> Result[int, NoMatch]:
    reserved = _subscription.effect_scope(reserved_cores())
    return warmed(reserved, main=getpid()) > run(core_limit=core_limit)


def first_batch(main: int) -> Result[FrozenList[tuple[Place, int]], Never]:
    return Ok((main,) * 4) >> each(where_and_worked, at_once=4) > run


def where_busily(main: int) -> Result[Place, Never]:
    _ = worked(BUSY_WORK)
    return Ok(where_quickly(main))


def waited_for_a_busy_worker(
    main: int,
) -> Result[FrozenList[Place], NoMatch]:
    flow = Ok((main,) * QUEUED) >> each(where_busily, at_once=QUEUED)
    return warmed(flow, main=main) > run(core_limit=2)


def holds_a_lock(pid: int) -> bool:
    locks = Path("/proc/locks").read_text(encoding="ascii").splitlines()
    return any(str(pid) in line.split() for line in locks)


@effect
async def lock_checked(main: int) -> Result[bool, Never]:
    held = holds_a_lock(main)
    return await sleep(0, Ok(held))


@do
def failed_once_a_core_is_held(main: int) -> Steps[None, str | NoMatch]:
    _ = yield from wait_for_lock(lock_checked(main) ^ find_where(bool))
    yield Err("a core is held")


@do
def after_a_cancelled_start(
    main: int,
) -> Steps[tuple[Place, int], NoMatch]:
    start = settled(Ok(main))
    first = yield from start >> where
    assert first is Place.IN_PLACE
    starting = collected((start >> where, failed_once_a_core_is_held(main)))
    ended = yield from starting.exited()
    assert ended == Err("a core is held"), ended
    later = yield from main >> worker_placement
    free = yield from _subscription.effect_scope(reserved_cores())
    return later, free


def where_beside(main: int, *, beside: object) -> Place:
    _ = beside
    return where(main)


@effect
async def journaled_by_a_worker(call: Call) -> Result[bool, Never]:
    return await sleep(
        0, Ok((call.number, Place.MOVED) in journal_entries(call))
    )


@do
def held_worker(call: Call) -> Steps[Fork[int, Never], NoMatch, Scope]:
    worker = yield from (settled(Ok(call)) >> held).forked()
    _ = yield from wait_for_worker(
        journaled_by_a_worker(call) ^ find_where(bool)
    )
    return worker


@do
def unpicklable_beside_a_busy_worker(
    first: Call,
    second: Call,
) -> Steps[Place, NoMatch, Scope]:
    start = settled(Ok(first.main))
    step = partial(where_beside, beside=(number for number in range(1)))
    _ = yield from settled(Ok(first)) >> held
    _ = yield from start >> step
    _ = yield from start >> step
    _ = yield from held_worker(second)
    place = yield from start >> step
    return place


def placed_beside_a_busy_worker(
    main: int,
) -> Result[Place, NoMatch]:
    with TemporaryDirectory() as folder:
        journal = str(Path(folder) / "held")
        first = Call(number=0, main=main, journal=journal)
        second = Call(number=1, main=main, journal=journal)
        flow = _subscription.effect_scope(
            unpicklable_beside_a_busy_worker(first, second)
        )
        return warmed(flow, main=main) > run(core_limit=2)


def slow_step_under_test_clock(
    *,
    core_limit: int | None,
) -> Result[Exit[int, TimedOut], Never]:
    flow = (settled(Ok(SLOW_WORK)) >> worked).limited(seconds=0.1)
    return twice(flow) > run(clock=TestClock(), core_limit=core_limit)


def limited_under_test_clock(
    main: int,
) -> Result[Exit[Place, object], NoMatch]:
    flow = (settled(Ok(main)) >> where).limited(seconds=1)
    return warmed(twice(flow), main=main) > run(clock=TestClock())


def labelled(found: Exit[object, object], *, name: str) -> tuple[str, str]:
    return name, repr(found)


def placement_report() -> str:
    main = getpid()
    batch = first_batch(main)
    ran = (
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
        > run
    )
    limited = twice(settled(Ok(main)) >> where) > run(core_limit=1)
    assert isinstance(ran, Ok), ran
    found = FrozenOrderedDict.of_pairs(ran.value) | FrozenOrderedDict(
        ("worker gone", repr(worker_gone(main))),
        ("each over slow inputs", repr(batch)),
        ("core limit 1", repr(limited)),
        ("limited under TestClock", repr(limited_under_test_clock(main))),
        ("killed idle worker", replaced_after_killing(main)),
        ("waited for a busy worker", repr(waited_for_a_busy_worker(main))),
        (
            "after a cancelled start",
            repr(after_a_cancelled_start(main) > run(core_limit=2)),
        ),
        (
            "unpicklable beside a busy worker",
            repr(placed_beside_a_busy_worker(main)),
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
            "slots left beside core limit 2",
            repr(slots_left_beside_a_pool(core_limit=2)),
        ),
        (
            "slots left beside the default",
            repr(slots_left_beside_a_pool(core_limit=None)),
        ),
    )
    encoded = Ok(found) >> encode(Json) > run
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
    main = Ok(getpid())
    flow = settled(main) >> where
    return repr(twice(flow) > run(core_limit=2))


if __name__ == "__main__":
    match argv:
        case [_, mode]:
            _ = stdout.write(observation_report(mode))
        case _:
            _ = stdout.write(placement_report())
