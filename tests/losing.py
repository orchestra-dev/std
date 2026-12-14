from collections.abc import Callable
from os import getpid
from pathlib import Path
from sys import argv, stdout
from typing import Final, Never, final

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import encoded_json
from std.effect import Effect, Exit, Random, Steps, do, each, settled
from std.record import record
from std.result import Ok
from std.runtime import run
from tests.lost_steps import (
    Call,
    Cutting,
    exiting_after,
    exiting_before,
    held,
    journal_entries,
    malformed,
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
        (settled(Ok(second)) >> held) ^ won_once_journaled(first),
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


def encoded(found: Lost) -> str:
    text = encoded_json(found, schema=Lost)
    assert isinstance(text, Ok)
    return text.value


def losing_report(folder: Path) -> str:
    found = FrozenOrderedDict((
        *(
            (step.__name__, encoded(stepped(step, folder=folder)))
            for step in (
                refused_here,
                exiting_before,
                exiting_after,
                unencodable,
                malformed,
            )
        ),
        ("sent_partly", encoded(partly_sent(folder))),
        ("cancelled", encoded(cancelled(folder))),
        ("each", each_over_three(folder)),
    ))
    text = encoded_json(found, schema=FrozenOrderedDict[str, str])
    assert isinstance(text, Ok)
    return text.value


if __name__ == "__main__":
    _, folder = argv
    _ = stdout.write(losing_report(Path(folder)))
