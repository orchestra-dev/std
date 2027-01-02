from asyncio import Event, Queue, sleep
from contextlib import asynccontextmanager, contextmanager, suppress
from enum import Enum
from functools import partial
from typing import Final, Never, final
lazy from collections.abc import AsyncGenerator, Generator, Sequence
lazy from types import TracebackType

import pytest
from hypothesis import given, strategies

from std import _subscription
from std.collections import FrozenList, FrozenOrderedSet
from std.effect import (
    Effect,
    Ending,
    Exit,
    Scope,
    Steps,
    TimedOut,
    collected,
    do,
    effect,
    entered,
)
from std.record import error, record, stateful
from std.result import Defect, Err, FailureError, Ok, Result
from std.runtime import TestClock, run
lazy from std.collections import OrderedSequence


@final
@error
class ReleaseFailedError(Exception):
    index: int


@final
@error
class AcquireCrashedError(Exception):
    index: int


class Outcome(Enum):
    SUCCEEDS = "succeeds"
    FAILS = "fails"


class Waiter(Enum):
    STAYS = "stays"
    LEAVES = "leaves"


@final
@record
class Acquisition:
    work: Outcome
    waiter: Waiter
    release: Outcome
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


def slots_of(cases: Sequence[Acquisition]) -> OrderedSequence[Slot]:
    return FrozenList.of(
        Slot(index=index, case=case, opened=Event())
        for index, case in enumerate(cases)
    )


def drained(journal: Queue[int]) -> OrderedSequence[int]:
    return FrozenList.of(journal.get_nowait() for _ in range(journal.qsize()))


@effect
async def acquired_once_open(history: History, slot: Slot) -> Result[int, int]:
    _ = await slot.opened.wait()
    if slot.case.work is Outcome.FAILS:
        return Err(slot.index)
    history.owned.put_nowait(slot.index)
    return Ok(slot.index)


@effect
async def crashing(slot: Slot) -> Result[int, Never]:
    _ = await slot.opened.wait()
    raise AcquireCrashedError(index=slot.index)


@effect
async def let_go(
    history: History,
    index: int,
    _: Ending,
    *,
    outcome: Outcome,
) -> Result[None, Never]:
    history.released.put_nowait(index)
    if outcome is Outcome.FAILS:
        raise ReleaseFailedError(index=index)
    return await sleep(0, Ok(None))


def held(history: History, slot: Slot) -> Effect[int, int, Scope]:
    return acquired_once_open(history, slot).released(
        by=partial(let_go, history, outcome=slot.case.release)
    )


def waited(
    history: History,
    slot: Slot,
) -> Effect[Exit[int, int | TimedOut], Never, Scope]:
    if slot.case.waiter is Waiter.LEAVES:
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
    history: History,
    slots: Sequence[Slot],
    *,
    order: Sequence[Slot],
) -> Effect[Closed, Never]:
    waiters = (answered(history, slot) for slot in slots)
    opening = opened_in(order).forked()

    @do
    def collect_after_start() -> Steps[Closed, Never, Scope]:
        yield from opening
        closed = yield from _subscription.effect_scope(
            collected(waiters)
        ).exited()
        return closed

    return _subscription.effect_scope(collect_after_start())


def received(slot: Slot) -> Exit[int, int | TimedOut]:
    return (
        Err(slot.index) if slot.case.work is Outcome.FAILS else Ok(slot.index)
    )


def expected(answer: Answer) -> bool:
    return answer.slot.case.waiter is Waiter.LEAVES or answer.ended == received(
        answer.slot
    )


OUTCOMES: Final = strategies.sampled_from(Outcome)
WAITERS: Final = strategies.sampled_from(Waiter)
TICKS: Final = strategies.integers(0, 3)
acquisitions: Final = strategies.lists(
    strategies.builds(
        Acquisition,
        work=OUTCOMES,
        waiter=WAITERS,
        release=OUTCOMES,
        ticks=TICKS,
    ),
    max_size=6,
)


def assert_closed(
    closed: Closed,
    *,
    failures: Sequence[ReleaseFailedError],
) -> None:
    match closed:
        case Ok(answers):
            assert not failures
            assert all(expected(answer) for answer in answers)
        case Defect(exception=ReleaseFailedError() as failure):
            assert (failure,) == failures
        case Defect(exception=ExceptionGroup() as failure):
            assert failure.exceptions == failures
        case other:
            pytest.fail(f"expected a closed scope, got {other!r}")


@given(cases=acquisitions, data=strategies.data())
def test_a_scope_releases_every_acquisition_once_in_reverse_completion(
    cases: Sequence[Acquisition],
    data: strategies.DataObject,
) -> None:
    slots = slots_of(cases)
    order = data.draw(strategies.permutations(slots))
    history = History(owned=Queue(), released=Queue())
    closed = (histories(history, slots, order=order) > run).value
    owned = drained(history.owned)
    failing = FrozenOrderedSet.of(
        slot.index for slot in slots if slot.case.release is Outcome.FAILS
    )
    failures = tuple(
        ReleaseFailedError(index=index)
        for index in reversed(owned)
        if index in failing
    )
    assert_closed(closed, failures=failures)
    required = {
        slot.index
        for slot in slots
        if slot.case.work is Outcome.SUCCEEDS
        and slot.case.waiter is Waiter.STAYS
    }
    permitted = {
        slot.index for slot in slots if slot.case.work is Outcome.SUCCEEDS
    }
    assert required <= set(owned) <= permitted
    assert len(owned) == len(set(owned))
    assert drained(history.released) == FrozenList.of(reversed(owned))


def test_a_cancelled_acquisition_ends_with_its_caller() -> None:
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.LEAVES,
        release=Outcome.SUCCEEDS,
        ticks=0,
    )
    slot = Slot(index=0, case=case, opened=Event())
    history = History(owned=Queue(), released=Queue())
    closing = _subscription.effect_scope(waited(history, slot)).limited(
        seconds=1
    )
    opening = opened_after(slot, seconds=2)
    assert (
        closing & opening > run(clock=TestClock()),
        drained(history.owned),
        drained(history.released),
    ) == (Ok((Err(TimedOut(seconds=0)), None)), FrozenList(), FrozenList())


def test_a_defect_during_acquisition_reaches_its_caller() -> None:
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.STAYS,
        release=Outcome.SUCCEEDS,
        ticks=0,
    )
    slot = Slot(index=0, case=case, opened=Event())
    slot.opened.set()
    history = History(owned=Queue(), released=Queue())
    found = crashing(slot).released(
        by=partial(let_go, history, outcome=Outcome.SUCCEEDS)
    )
    assert (_subscription.effect_scope(found).exited() > run) == Ok(
        Defect(exception=AcquireCrashedError(index=0))
    )
    assert drained(history.released) == FrozenList()


def test_a_scope_keeps_a_failed_result_alongside_a_release_failure() -> None:
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.STAYS,
        release=Outcome.FAILS,
        ticks=0,
    )
    slot = Slot(index=0, case=case, opened=Event())
    slot.opened.set()
    history = History(owned=Queue(), released=Queue())

    @do
    def fail() -> Steps[None, int | str, Scope]:
        yield from held(history, slot)
        yield Err("body")

    found = fail()
    match (_subscription.effect_scope(found).exited() > run).value:
        case Defect(exception=ExceptionGroup() as failure):
            assert failure.exceptions == (
                FailureError(error="body"),
                ReleaseFailedError(index=0),
            )
        case other:
            pytest.fail(f"expected a combined defect, got {other!r}")


@contextmanager
def sync_release_failure() -> Generator[None]:
    try:
        yield
    finally:
        raise ReleaseFailedError(index=0)


@asynccontextmanager
async def suppress_release_failure(
    seen: Queue[ReleaseFailedError],
) -> AsyncGenerator[None]:
    try:
        yield
    except ReleaseFailedError as failure:
        seen.put_nowait(failure)


@effect
async def propagate_release_failure(
    _: None,
    ending: Ending,
) -> Result[None, Never]:
    match ending:
        case Defect(exception=problem):
            raise problem
        case _:
            return await sleep(0, Ok(None))


def test_a_scope_keeps_release_failures_across_entered_managers() -> None:
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.STAYS,
        release=Outcome.FAILS,
        ticks=0,
    )
    slot = Slot(index=1, case=case, opened=Event())
    slot.opened.set()
    history = History(owned=Queue(), released=Queue())
    seen = Queue[ReleaseFailedError]()
    first = entered(sync_release_failure, catching=OSError)
    second = entered(
        partial(suppress_release_failure, seen), catching=OSError
    ).released(by=propagate_release_failure)

    @do
    def nested() -> Steps[int, OSError | int, Scope]:
        yield from first
        yield from second
        opened = yield from held(history, slot)
        return opened

    match (_subscription.effect_scope(nested()).exited() > run).value:
        case Defect(exception=ExceptionGroup() as failure):
            assert failure.exceptions == (
                ReleaseFailedError(index=1),
                ReleaseFailedError(index=0),
            )
        case other:
            pytest.fail(f"expected a combined defect, got {other!r}")
    assert seen.get_nowait() == ReleaseFailedError(index=1)


@pytest.mark.parametrize(
    ("body", "failures"),
    [
        (Ok(None), (ReleaseFailedError(index=0),)),
        (
            Err("body"),
            (FailureError(error="body"), ReleaseFailedError(index=0)),
        ),
    ],
)
def test_a_scope_reports_a_suppressed_release_failure(
    body: Result[None, str],
    failures: Sequence[BaseException],
) -> None:
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.STAYS,
        release=Outcome.FAILS,
        ticks=0,
    )
    slot = Slot(index=0, case=case, opened=Event())
    slot.opened.set()
    history = History(owned=Queue(), released=Queue())
    seen = Queue[ReleaseFailedError]()
    outside = entered(partial(suppress_release_failure, seen), catching=OSError)

    @do
    def nested() -> Steps[None, OSError | int | str, Scope]:
        yield from outside
        yield from held(history, slot)
        yield from body

    found = _subscription.effect_scope(nested())
    match (found.exited() > run).value:
        case Defect(exception=ExceptionGroup() as failure):
            assert failure.exceptions == failures
        case Defect(exception=failure):
            assert (failure,) == failures
        case other:
            pytest.fail(f"expected a release defect, got {other!r}")
    assert seen.get_nowait() == ReleaseFailedError(index=0)


def test_a_scope_keeps_a_body_exception_when_its_release_suppresses_it() -> (
    None
):
    case = Acquisition(
        work=Outcome.SUCCEEDS,
        waiter=Waiter.STAYS,
        release=Outcome.SUCCEEDS,
        ticks=0,
    )
    slot = Slot(index=0, case=case, opened=Event())
    slot.opened.set()
    outside = entered(partial(suppress, AcquireCrashedError), catching=OSError)

    @do
    def crash() -> Steps[int, OSError, Scope]:
        yield from outside
        never_reached = yield from crashing(slot)
        return never_reached

    assert (_subscription.effect_scope(crash()).exited() > run) == Ok(
        Defect(exception=AcquireCrashedError(index=0))
    )


def test_a_scope_keeps_a_body_failure_when_its_release_suppresses_it() -> None:
    outside = entered(partial(suppress, Exception), catching=OSError)

    @do
    def fail() -> Steps[None, OSError | str, Scope]:
        yield from outside
        yield Err("body")

    assert (fail() > run) == Err("body")


@final
class StopOnRelease:
    def __enter__(self) -> None:
        return None

    def __exit__(
        self,
        _kind: type[BaseException] | None,
        _raised: BaseException | None,
        _trace: TracebackType | None,
    ) -> None:
        raise StopIteration


@asynccontextmanager
async def suppress_stop(seen: Queue[object]) -> AsyncGenerator[None]:
    try:
        yield
    except StopIteration as failure:
        seen.put_nowait(failure)


def test_a_scope_passes_the_original_release_exception_to_outer_managers() -> (
    None
):
    seen = Queue[object]()
    outside = entered(partial(suppress_stop, seen), catching=OSError)
    inside = entered(StopOnRelease, catching=OSError)

    @do
    def opened() -> Steps[None, OSError, Scope]:
        yield from outside
        yield from inside

    match (_subscription.effect_scope(opened()).exited() > run).value:
        case Defect(exception=ExceptionGroup() as failure):
            assert failure.exceptions == (seen.get_nowait(),)
        case other:
            pytest.fail(f"expected the original release defect, got {other!r}")
