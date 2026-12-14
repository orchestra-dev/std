from asyncio import Event, Queue, sleep
from functools import partial
from typing import Final, Never, final
lazy from collections.abc import Sequence

import pytest
from hypothesis import given, strategies

from std.collections import FrozenList
from std.effect import (
    Effect,
    Ending,
    Exit,
    Scope,
    TimedOut,
    collected,
    effect,
    scoped,
)
from std.record import error, record, stateful
from std.result import Defect, Err, Ok, Result
from std.runtime import TestClock, run


@final
@error
class ReleaseFailedError(Exception):
    index: int


@final
@error
class AcquireCrashedError(Exception):
    index: int


@final
@record
class Acquisition:
    fails: bool
    abandoned: bool
    release_fails: bool
    ticks: int


@final
@stateful
class Slot:
    index: int
    case: Acquisition
    opened: Event


@final
@stateful
class History:
    owned: Queue[int]
    released: Queue[int]


@final
@record
class Answer:
    slot: Slot
    ended: Exit[int, int | TimedOut]


def slots_of(cases: Sequence[Acquisition]) -> FrozenList[Slot]:
    return FrozenList(
        Slot(index=index, case=case, opened=Event())
        for index, case in enumerate(cases)
    )


def drained(journal: Queue[int]) -> FrozenList[int]:
    return FrozenList(journal.get_nowait() for _ in range(journal.qsize()))


@effect
async def acquired_once_open(history: History, slot: Slot) -> Result[int, int]:
    _ = await slot.opened.wait()
    if slot.case.fails:
        return Err(slot.index)
    history.owned.put_nowait(slot.index)
    return Ok(slot.index)


@effect
async def crashing(slot: Slot) -> Result[int, Never]:
    _ = await slot.opened.wait()
    raise AcquireCrashedError(index=slot.index)


@effect
async def let_go(
    history: History, index: int, _: Ending, *, fails: bool
) -> Result[None, Never]:
    history.released.put_nowait(index)
    if fails:
        raise ReleaseFailedError(index=index)
    return await sleep(0, Ok(None))


def held(history: History, slot: Slot) -> Effect[int, int, Scope]:
    return acquired_once_open(history, slot).released(
        by=partial(let_go, history, fails=slot.case.release_fails)
    )


def waited(
    history: History, slot: Slot
) -> Effect[Exit[int, int | TimedOut], Never, Scope]:
    if slot.case.abandoned:
        return held(history, slot).limited(seconds=0).exited()
    return held(history, slot).exited()


def answer_for(slot: Slot, ended: Exit[int, int | TimedOut]) -> Answer:
    return Answer(slot=slot, ended=ended)


def answered(history: History, slot: Slot) -> Effect[Answer, Never, Scope]:
    return waited(history, slot) >> partial(answer_for, slot)


@effect
async def opened_in(order: Sequence[Slot]) -> Result[None, Never]:
    for slot in order:
        for _ in range(slot.case.ticks):
            await sleep(0)
        slot.opened.set()
    return Ok(None)


@effect
async def opened_after(slot: Slot, *, seconds: float) -> Result[None, Never]:
    await sleep(seconds)
    return Ok(slot.opened.set())


type Closed = Exit[FrozenList[Answer], Never]


def histories(
    history: History, slots: Sequence[Slot], *, order: Sequence[Slot]
) -> Effect[Closed, Never]:
    waiters = (answered(history, slot) for slot in slots)
    opening = opened_in(order).forked()
    return scoped(opening >> scoped(collected(waiters)).exited())


def received(slot: Slot) -> Exit[int, int | TimedOut]:
    return Err(slot.index) if slot.case.fails else Ok(slot.index)


def expected(answer: Answer) -> bool:
    return answer.slot.case.abandoned or answer.ended == received(answer.slot)


acquisitions: Final = strategies.lists(
    strategies.builds(
        Acquisition,
        fails=strategies.booleans(),
        abandoned=strategies.booleans(),
        release_fails=strategies.booleans(),
        ticks=strategies.integers(0, 3),
    ),
    max_size=6,
)


@given(cases=acquisitions, data=strategies.data())
def test_a_scope_releases_every_acquisition_once_in_reverse_completion(
    cases: Sequence[Acquisition], data: strategies.DataObject
) -> None:
    slots = slots_of(cases)
    order = data.draw(strategies.permutations(slots))
    history = History(owned=Queue(), released=Queue())
    closed = run(histories(history, slots, order=order)).value
    owned = drained(history.owned)
    failing = any(
        slot.case.release_fails for slot in slots if slot.index in owned
    )
    match closed:
        case Ok(answers):
            assert not failing
            assert all(expected(answer) for answer in answers)
        case Defect(exception=ReleaseFailedError()):
            assert failing
        case other:
            pytest.fail(f"expected a closed scope, got {other!r}")
    assert sorted(owned) == [
        slot.index for slot in slots if not slot.case.fails
    ]
    assert drained(history.released) == FrozenList(reversed(owned))


def test_a_scope_cancelled_while_closing_releases_what_arrives_later() -> None:
    case = Acquisition(
        fails=False, abandoned=True, release_fails=False, ticks=0
    )
    slot = Slot(index=0, case=case, opened=Event())
    history = History(owned=Queue(), released=Queue())
    closing = scoped(waited(history, slot)).limited(seconds=1)
    opening = opened_after(slot, seconds=2)
    assert (
        run(closing & opening, clock=TestClock()),
        drained(history.owned),
        drained(history.released),
    ) == (Err(TimedOut(seconds=1)), FrozenList((0,)), FrozenList((0,)))


def test_an_acquisition_crash_its_waiter_missed_ends_the_scope() -> None:
    case = Acquisition(
        fails=False, abandoned=True, release_fails=False, ticks=0
    )
    slot = Slot(index=0, case=case, opened=Event())
    history = History(owned=Queue(), released=Queue())
    abandoned = (
        crashing(slot)
        .released(by=partial(let_go, history, fails=False))
        .limited(seconds=0)
        .exited()
    )
    flow = scoped(abandoned >> opened_after(slot, seconds=0)).exited()
    match run(flow).value:
        case Defect(exception=AcquireCrashedError(index=0)):
            assert drained(history.released) == FrozenList()
        case other:
            pytest.fail(f"expected the crash, got {other!r}")
