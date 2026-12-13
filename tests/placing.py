from asyncio import sleep
from collections.abc import Callable
from functools import partial
from operator import ne
from os import getpid, kill
from pathlib import Path
from signal import SIGKILL
from sys import stdout
from time import perf_counter
from typing import Final, Never

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import encoded_json
from std.effect import (
    Effect,
    Exit,
    Random,
    Steps,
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
    Replaced,
    Where,
    made_later,
    moving,
    nested,
    raised,
    reported_err,
    reported_ok,
    staying,
    where,
    where_and_worked,
    where_slowly,
    worked,
    worker_pid,
)
lazy from tests.parent_only import where_imported_here

WARMING: Final = Spaced(seconds=0.01) & Times(count=3000)
HELD_WORK: Final = WORK * 1000
PROMPT_SECONDS: Final = 5.0
SIBLING_SECONDS: Final = 0.5


@do
def twice[T, E](flow: Effect[T, E]) -> Steps[Exit[T, E], Never]:
    _ = yield from flow.exited()
    return (yield from flow.exited())


def moved(found: Where) -> bool:
    return found == "moved"


@do
def warmed[T, E](flow: Effect[T, E], *, main: int) -> Steps[T, E, Random]:
    _ = yield from (settled(Ok(main)) >> where).repeated(WARMING, until=moved)
    return (yield from flow)


def called(found: Callable[[], Where]) -> Where:
    return found()


def where_in_main(main: int) -> Where:
    _ = worked(WORK)
    return "moved" if getpid() != main else "in place"


def where_given(_: object, *, main: int) -> Where:
    return where(main)


@do
def crossing_after_one_that_cannot(main: int) -> Steps[Where, Never]:
    step = partial(where_given, main=main)
    _ = yield from (settled(Ok(n for n in range(1))) >> step).exited()
    return (yield from settled(Ok(main)) >> step)


def flows(main: int) -> FrozenOrderedDict[str, Effect[object, object]]:
    start = settled(Ok(main))
    steps = moving() | staying()
    unpicklable = partial(where_given, main=main)
    return FrozenOrderedDict((
        *((name, start >> step) for name, step in steps.items()),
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


def first_batch(main: int) -> Result[FrozenList[tuple[Where, int]], Never]:
    return run(settled(Ok((main,) * 4)) >> each(where_and_worked))


def limited_under_test_clock(main: int) -> Result[Exit[Where, object], Never]:
    flow = (settled(Ok(main)) >> where_slowly).limited(seconds=1)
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


def place(found: tuple[Where, int]) -> Where:
    placed, _ = found
    return placed


@do
def after_cancelling(
    flow: Effect[object, object], *, main: int
) -> Steps[Cancelling, Never]:
    before = children(main)
    began = perf_counter()
    ended = yield from flow.exited()
    seconds = perf_counter() - began
    killed = FrozenList(pid for pid in before - children(main) if gone(pid))
    following = yield from settled(Ok((main,) * len(before))) >> each(
        where_and_worked
    )
    return Cancelling(
        ended=repr(ended),
        prompt=seconds < PROMPT_SECONDS,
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
            ("each over slow inputs", repr(batch)),
            ("core limit 1", repr(limited)),
            ("limited under TestClock", repr(limited_under_test_clock(main))),
            ("killed idle worker", replaced_after_killing(main)),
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
    _ = stdout.write(placement_report())
