from collections.abc import Callable
from functools import partial
from os import getpid, kill
from sys import argv, stdout
from time import perf_counter
from typing import Final, Never, TypedDict

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import encoded_json
from std.effect import Effect, Exit, Steps, collected, do, each, settled
from std.result import Ok
from std.runtime import run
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
    worked,
    worked_out,
    worker_pid,
)
lazy from tests.parent_only import where_imported_here

BENCHMARK_INPUTS: Final = FrozenList((12_000_000,) * 8)


class Benchmark(TypedDict, closed=True):
    equal: bool
    speedup: float


@do
def twice[T, E](flow: Effect[T, E]) -> Steps[Exit[T, E], Never]:
    _ = yield from flow.exited()
    return (yield from flow.exited())


def called(found: Callable[[], Where]) -> Where:
    return found()


def where_in_main(main: int) -> Where:
    _ = worked(WORK)
    return "moved" if getpid() != main else "in place"


def where_given(_: object, *, main: int) -> Where:
    return where(main)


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
    match run(twice(settled(Ok(main)) >> worker_pid)):
        case Ok(Ok(pid)):
            return gone(pid)
        case _:
            return False


def labelled(found: Exit[object, object], *, name: str) -> tuple[str, str]:
    return name, repr(found)


def placement_report() -> str:
    main = getpid()
    ran = run(
        collected(
            (
                twice(flow) >> partial(labelled, name=name)
                for name, flow in flows(main).items()
            ),
            at_once=1,
        )
    )
    limited = run(twice(settled(Ok(main)) >> where), core_limit=1)
    found = FrozenOrderedDict(ran.value) | FrozenOrderedDict((
        ("worker gone", repr(worker_gone(main))),
        ("core limit 1", repr(limited)),
    ))
    encoded = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(encoded, Ok)
    return encoded.value


def benchmark_report() -> str:
    began = perf_counter()
    alone = run(each(worked_out)(BENCHMARK_INPUTS), core_limit=1)
    middle = perf_counter()
    spread = run(each(worked_out)(BENCHMARK_INPUTS))
    ended = perf_counter()
    speedup = (middle - began) / (ended - middle)
    measured = Benchmark(equal=alone == spread, speedup=speedup)
    encoded = encoded_json(measured, schema=Benchmark)
    assert isinstance(encoded, Ok)
    return encoded.value


if __name__ == "__main__":
    _, scenario = argv
    _ = stdout.write(
        benchmark_report() if scenario == "benchmark" else placement_report()
    )
