from collections.abc import Callable
from functools import partial
from os import getpid, kill
from sys import stdout
from typing import Final, Never

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import encoded_json
from std.effect import Effect, Exit, Random, Steps, collected, do, each, settled
from std.result import Ok, Result
from std.runtime import TestClock, run
from std.schedule import Spaced, Times
from std.stream import streamed
from tests.moved_steps import (
    WORK,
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


def first_batch(main: int) -> Result[FrozenList[tuple[Where, int]], Never]:
    return run(settled(Ok((main,) * 4)) >> each(where_and_worked))


def limited_under_test_clock(main: int) -> Result[Exit[Where, object], Never]:
    flow = (settled(Ok(main)) >> where_slowly).limited(seconds=1)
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
        ("each over slow inputs", repr(batch)),
        ("core limit 1", repr(limited)),
        ("limited under TestClock", repr(limited_under_test_clock(main))),
    ))
    encoded = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(encoded, Ok)
    return encoded.value


if __name__ == "__main__":
    _ = stdout.write(placement_report())
