from asyncio import sleep
from collections.abc import Callable, Sequence
from functools import partial
from operator import ne
from os import getpid, kill
from pathlib import Path
from signal import SIGKILL
from sys import addaudithook, stdout
from tracemalloc import Filter, start, stop, take_snapshot
from typing import Final, Never, final

from std.collections import FrozenList, FrozenOrderedDict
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
    settled,
)
from std.result import Err, Ok, Result
from std.runtime import TestClock, reserved_cores, run
from std.schedule import Spaced, Times
from std.stream import scoped, streamed
from tests.moved_steps import (
    WORK,
    Cancelling,
    Pid,
    Place,
    Replaced,
    Working,
    logged,
    made_later,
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
lazy from tests.parent_only import where_imported_here

WARMING: Final = Spaced(seconds=0.01) & Times(count=3000)
WATCHING: Final = Spaced(seconds=0) & Times(count=100_000)
HELD_WORK: Final = WORK * 1000
SLOW_WORK: Final = WORK * 9
BUSY_WORK: Final = WORK * 40
QUEUED: Final = 5
CLOSURES: Final = 10_000
SIBLING_SECONDS: Final = 0.5
PLACEMENT: Final = "*/std/_placement.py"


@do
def twice[T, E](flow: Effect[T, E]) -> Steps[Exit[T, E], Never]:
    _ = yield from flow.exited()
    return (yield from flow.exited())


def moved(found: Place) -> bool:
    return found is Place.MOVED


@do
def warmed[T, E](flow: Effect[T, E], *, main: int) -> Steps[T, E, Random]:
    _ = yield from (settled(Ok(main)) >> where).repeated(WARMING, until=moved)
    return (yield from flow)


def called(found: Callable[[], Place]) -> Place:
    return found()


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


def where_sized(size: int, *, main: int) -> Result[Place, Never]:
    _ = worked(size)
    return Ok(where_quickly(main))


def after_the_first_two(found: Sequence[Place]) -> tuple[Place, ...]:
    _, _, *rest = found
    return tuple(rest)


def after_one_slow_sample(main: int) -> Effect[tuple[Place, ...], Never]:
    sizes = settled(Ok((WORK, 1, 1, 1)))
    step = partial(where_sized, main=main)
    return sizes >> each(step, at_once=1) >> after_the_first_two


def flows(main: int) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    unpicklable = partial(where_given, main=main)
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
        (
            "value that can't cross",
            settled(Ok(n for n in range(1))) >> unpicklable,
        ),
        (
            "value that crosses after one that can't",
            crossing_after_one_that_cannot(main),
        ),
        ("result that can't cross", start >> made_later >> called),
        ("module that can't import", start >> where_imported_here),
        (
            "stream each",
            streamed(FrozenList((main, main)))
            .each(where, at_once=1)
            .collected(),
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
    kill(pid, SIGKILL)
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
    return (yield from (settled(Ok(BUSY_WORK)) >> worked) ^ (start >> step))


def raced_beside_a_busy_worker(main: int) -> Result[Place | int, Never]:
    flow = unpicklable_beside_a_busy_worker(main)
    return run(warmed(flow, main=main), core_limit=2)


@final
class Spawns:
    __slots__: Sequence[str] = ("count",)

    def __init__(self) -> None:
        self.count: int = 0


spawns: Final = Spawns()


def spawn_counted(event: str, _: Sequence[object]) -> None:
    if event == "os.posix_spawn":
        spawns.count += 1


@do
def ended_by_a_cancel(main: int) -> Steps[Exit[int, object], Never, Random]:
    _ = yield from settled(Ok(WORK)) >> worked
    cancelled = held().limited(seconds=0.05).exited()
    return (yield from warmed(cancelled, main=main))


def spawned_for_a_run_ended_by_a_cancel(main: int) -> int:
    before = spawns.count
    _ = run(ended_by_a_cancel(main), core_limit=2)
    return spawns.count - before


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


def children(main: int) -> frozenset[int]:
    listed = (
        found.read_text(encoding="ascii").split()
        for found in Path(f"/proc/{main}/task").glob("*/children")
    )
    return frozenset(int(pid) for pids in listed for pid in pids)


def held() -> Effect[int, Never]:
    return settled(Ok(HELD_WORK)) >> worked


@effect
async def failed_after(seconds: float) -> Result[int, str]:
    return await sleep(seconds, Err("failed"))


@effect
async def won_after(seconds: float) -> Result[int, Never]:
    return await sleep(seconds, Ok(-1))


def cancelled() -> FrozenOrderedDict[str, Effect[object, object]]:
    return FrozenOrderedDict((
        ("limited on a moved step", held().limited(seconds=0.05)),
        (
            "failing sibling in collected",
            collected((held(), held(), failed_after(SIBLING_SECONDS))),
        ),
        ("lost race", held() ^ won_after(SIBLING_SECONDS)),
    ))


def place(found: tuple[Place, int]) -> Place:
    placed, _ = found
    return placed


@do
def after_cancelling(
    flow: Effect[object, object], *, main: int
) -> Steps[Cancelling, Never]:
    before = children(main)
    ended = yield from flow.exited()
    killed = FrozenList(pid for pid in before - children(main) if gone(pid))
    following = yield from settled(Ok((main,) * len(before))) >> each(
        where_and_worked
    )
    return Cancelling(
        ended=repr(ended),
        killed=len(killed),
        following=FrozenList(place(found) for found in following),
        replaced=len(children(main)) == len(before),
    )


def named(found: Cancelling, *, name: str) -> tuple[str, str]:
    encoded = encoded_json(found, schema=Cancelling)
    assert isinstance(encoded, Ok)
    return name, encoded.value


@do
def cancellations(main: int) -> Steps[FrozenList[tuple[str, str]], Never]:
    _ = yield from settled(Ok(WORK)) >> worked
    _ = yield from settled(Ok(main)) >> where_and_worked
    return (
        yield from collected(
            (
                after_cancelling(flow, main=main) >> partial(named, name=name)
                for name, flow in cancelled().items()
            ),
            at_once=1,
        )
    )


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
    cancelling = run(warmed(cancellations(main), main=main))
    found = (
        FrozenOrderedDict(ran.value)
        | FrozenOrderedDict(cancelling.value)
        | FrozenOrderedDict((
            ("worker gone", repr(worker_gone(main))),
            ("main", str(main)),
            ("each over slow inputs", repr(batch)),
            (
                "one slow sample before fast ones",
                repr(run(warmed(after_one_slow_sample(main), main=main))),
            ),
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
                "spawned for a run ended by a cancel",
                str(spawned_for_a_run_ended_by_a_cancel(main)),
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
    )
    encoded = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(encoded, Ok)
    return encoded.value


if __name__ == "__main__":
    addaudithook(spawn_counted)
    _ = stdout.write(placement_report())
