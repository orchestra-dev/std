from collections.abc import Callable
from os import getpid
from pathlib import Path
from sys import argv, stdout
from typing import Final, Never, final

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import encoded_json
from std.effect import Effect, Exit, Random, Steps, do, each, settled
from std.record import record
from std.result import Defect, Ok
from std.runtime import run
from tests.lost_steps import (
    Call,
    Cutting,
    RefusedError,
    children,
    exiting_after,
    exiting_before,
    held,
    journal_entries,
    malformed,
    missing,
    raised_unpicklable,
    refusing,
    sent_partly,
    unencodable,
)
from tests.moved_steps import Place, where
from tests.placing import WARMING, moved, warmed
lazy from tests.parent_only import refused_here

CORE_LIMIT: Final = 2
INPUTS: Final = 3


@final
@record
class Lost:
    ended: str
    journal: FrozenList[tuple[int, Place]]
    later: Place


@final
@record
class Raising:
    raised: str
    journal: FrozenList[tuple[int, Place]]
    workers_kept: bool
    later: Place


def call(number: int, *, journal: Path) -> Call:
    return Call(number=number, main=getpid(), journal=str(journal))


def journaled_by_a_worker(first: Call) -> int:
    return journal_entries(first).count((1, Place.MOVED))


def won(_: int) -> int:
    return -1


def won_once_journaled(first: Call) -> Effect[int, Never, Random]:
    journaled = settled(Ok(first)) >> journaled_by_a_worker
    return journaled.repeated(WARMING, until=bool) >> won


@do
def lost[T](
    lost_call: Effect[T, Never, Random],
    *,
    first: Effect[object, Never],
    given: Call,
) -> Steps[Lost, Never, Random]:
    _ = yield from first
    ended: Exit[T, Never] = yield from lost_call.exited()
    later = yield from (settled(Ok(given.main)) >> where).repeated(
        WARMING, until=moved
    )
    return Lost(ended=repr(ended), journal=journal_entries(given), later=later)


def stepped[T](step: Callable[[Call], T], *, folder: Path) -> Lost:
    first = call(0, journal=folder / step.__name__)
    second = call(1, journal=folder / step.__name__)
    flow = lost(
        settled(Ok(second)) >> step,
        first=settled(Ok(first)) >> step,
        given=first,
    )
    return run(warmed(flow, main=first.main), core_limit=CORE_LIMIT).value


def partly_sent(folder: Path) -> Lost:
    first = call(0, journal=folder / "sent_partly")
    cutting = Cutting(call=call(1, journal=folder / "sent_partly"))
    flow = lost(
        settled(Ok(cutting)) >> sent_partly,
        first=settled(Ok(first)) >> sent_partly,
        given=first,
    )
    return run(warmed(flow, main=first.main), core_limit=CORE_LIMIT).value


def cancelled(folder: Path) -> Lost:
    first = call(0, journal=folder / "held")
    second = call(1, journal=folder / "held")
    flow = lost(
        (settled(Ok(second)) >> held).race_with(won_once_journaled(first)),
        first=settled(Ok(first)) >> held,
        given=first,
    )
    return run(warmed(flow, main=first.main), core_limit=CORE_LIMIT).value


def each_over_three(folder: Path) -> str:
    first = call(0, journal=folder / "each")
    calls = FrozenList(
        call(number, journal=folder / "each") for number in range(INPUTS)
    )
    flow = (settled(Ok(calls)) >> each(exiting_after)).exited()
    found = run(warmed(flow, main=getpid()), core_limit=CORE_LIMIT)
    counted = FrozenList(number for number, _ in journal_entries(first))
    once = all(counted.count(number) <= 1 for number in range(INPUTS))
    return repr((found, once))


def described(ended: Exit[int, Never]) -> str:
    match ended:
        case Defect(exception=RefusedError(path=path, code=code) as refused):
            return repr((str(refused), path, code))
        case Defect(exception=exception):
            return repr((type(exception).__name__, str(exception)))
        case _:
            return repr(ended)


@do
def raised_after(
    step: Callable[[Call], int], *, first: Call, second: Call
) -> Steps[Raising, Never, Random]:
    _ = yield from settled(Ok(first)) >> step
    before = children(first.main)
    ended = yield from (settled(Ok(second)) >> step).exited()
    kept = children(first.main) == before
    later = yield from (settled(Ok(first.main)) >> where).repeated(
        WARMING, until=moved
    )
    return Raising(
        raised=described(ended),
        journal=journal_entries(first),
        workers_kept=kept,
        later=later,
    )


def raising(step: Callable[[Call], int], *, folder: Path) -> str:
    first = call(0, journal=folder / step.__name__)
    second = call(1, journal=folder / step.__name__)
    flow = raised_after(step, first=first, second=second)
    found = run(warmed(flow, main=first.main), core_limit=CORE_LIMIT).value
    return encoded(found, schema=Raising)


def raising_in_place(step: Callable[[Call], int], *, folder: Path) -> str:
    second = call(1, journal=folder / step.__name__)
    flow = (settled(Ok(second)) >> step).exited()
    return described(run(flow, core_limit=1).value)


def encoded[T](found: T, *, schema: type[T]) -> str:
    text = encoded_json(found, schema=schema)
    assert isinstance(text, Ok)
    return text.value


def losing_report(folder: Path) -> str:
    found = FrozenOrderedDict((
        *(
            (step.__name__, encoded(stepped(step, folder=folder), schema=Lost))
            for step in (
                refused_here,
                exiting_before,
                exiting_after,
                unencodable,
                malformed,
                raised_unpicklable,
            )
        ),
        ("sent_partly", encoded(partly_sent(folder), schema=Lost)),
        ("cancelled", encoded(cancelled(folder), schema=Lost)),
        *(
            entry
            for step in (refusing, missing)
            for entry in (
                (f"raising {step.__name__}", raising(step, folder=folder)),
                (
                    f"raising {step.__name__} in place",
                    raising_in_place(step, folder=folder),
                ),
            )
        ),
        ("each", each_over_three(folder)),
    ))
    text = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(text, Ok)
    return text.value


if __name__ == "__main__":
    _, folder = argv
    _ = stdout.write(losing_report(Path(folder)))
