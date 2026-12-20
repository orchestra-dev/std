from collections.abc import Callable, Sequence
from os import getpid
from pathlib import Path
from sys import argv, stdout
from typing import Final, Never, TypeForm, final

from std import _subscription
from std.codec import Json, encode
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Effect,
    Exit,
    Random,
    Scope,
    Steps,
    collected,
    do,
    settled,
)
from std.record import record
from std.result import Defect, Ok
from std.runtime import RemoteStepError, run
from std.stream import each
from tests import lost_steps
from tests.lost_steps import (
    Call,
    DeclaredCall,
    DeclaredError,
    DeclaredFields,
    RefusedError,
    UnprintableError,
    calls,
    children,
    declared,
    exiting_after,
    exiting_before,
    generated_declared,
    held,
    journal_entries,
    malformed,
    missing,
    mutated_import,
    mutated_missing,
    raised_unpicklable,
    reduced,
    refusing,
    slotted_declared,
    unencodable,
    unprintable,
)
from tests.moved_steps import Place, where, worker_pid
from tests.placing import WARMING, held_worker, moved, warmed
lazy from tests.parent_only_steps import work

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


@final
@record
class GeneratedReport:
    expected: FrozenList[DeclaredFields]
    local: FrozenList[DeclaredFields]
    moved: FrozenList[DeclaredFields]
    main: int
    local_journal: FrozenList[tuple[int, int]]
    moved_journal: FrozenList[tuple[int, int]]


def failure_fields(ended: Exit[int, Never]) -> DeclaredFields:
    match ended:
        case Defect(exception=DeclaredError(path=path, code=code)):
            return DeclaredFields(path=path, code=code)
        case _:
            raise AssertionError(repr(ended))


@do
def generated_observations(
    expected: Sequence[DeclaredFields], *, journal: Path
) -> Steps[FrozenList[DeclaredFields], Never]:
    sample = DeclaredCall(
        call=call(0, journal=journal), fields=DeclaredFields(path="", code=0)
    )
    _ = yield from settled(Ok(sample)) >> generated_declared
    return (
        yield from collected(
            (
                (
                    settled(
                        Ok(
                            DeclaredCall(
                                call=call(number, journal=journal),
                                fields=fields,
                            )
                        )
                    )
                    >> generated_declared
                ).exited()
                >> failure_fields
                for number, fields in enumerate(expected, start=1)
            ),
            at_once=1,
        )
    )


def generated_report(folder: Path) -> str:
    expected = FrozenList(
        DeclaredFields(
            path=f"input-{number * number}.csv", code=100 - number * 31
        )
        for number in range(12)
    )
    local_journal = folder / "generated-local"
    moved_journal = folder / "generated-moved"
    main = getpid()
    local = run(
        generated_observations(expected, journal=local_journal), core_limit=1
    ).value
    flow = warmed(
        generated_observations(expected, journal=moved_journal), main=main
    )
    moved = run(flow, core_limit=CORE_LIMIT).value
    report = GeneratedReport(
        expected=expected,
        local=local,
        moved=moved,
        main=main,
        local_journal=calls(call(0, journal=local_journal)),
        moved_journal=calls(call(0, journal=moved_journal)),
    )
    return encoded(report, schema=GeneratedReport)


def call(number: int, *, journal: Path) -> Call:
    return Call(number=number, main=getpid(), journal=str(journal))


@do
def cancelled_after_start(call: Call) -> Steps[int, Never, Random | Scope]:
    worker = yield from held_worker(call)
    yield from worker.interrupted()
    return -1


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


def cancelled(folder: Path) -> tuple[Lost, bool]:
    first = call(0, journal=folder / "held")
    second = call(1, journal=folder / "held")
    flow = lost(
        _subscription.effect_scope(cancelled_after_start(second)),
        first=settled(Ok(first)) >> held,
        given=first,
    )
    result = run(warmed(flow, main=first.main), core_limit=CORE_LIMIT).value
    ((_, worker),) = (
        (number, pid) for number, pid in calls(first) if number == 1
    )
    return result, lost_steps.ended(worker)


def each_over_three(folder: Path) -> str:
    first = call(0, journal=folder / "each")
    calls = FrozenList(
        call(number, journal=folder / "each") for number in range(INPUTS)
    )
    flow = (Ok(calls) >> each(exiting_after)).exited()
    found = run(warmed(flow, main=getpid()), core_limit=CORE_LIMIT)
    counted = FrozenList(number for number, _ in journal_entries(first))
    once = all(counted.count(number) <= 1 for number in range(INPUTS))
    return repr((found, once))


def described(ended: Exit[int, Never]) -> str:
    match ended:
        case Defect(exception=RefusedError(path=path, code=code) as refused):
            return repr((str(refused), path, code))
        case Defect(exception=RemoteStepError() as remote):
            return str(remote)
        case Defect(exception=DeclaredError(path=path, code=code)):
            return repr((path, code))
        case Defect(
            exception=FileNotFoundError(
                errno=number,
                strerror=detail,
                filename=str() as name,
                filename2=str() as other,
            )
        ):
            return repr((number, detail, name, other))
        case Defect(exception=exception):
            message = (
                repr(exception)
                if isinstance(exception, UnprintableError)
                else str(exception)
            )
            return repr((type(exception).__name__, message))
        case _:
            return repr(ended)


@do
def raised_after(
    step: Callable[[Call], int], *, first: Call, second: Call
) -> Steps[Raising, Never, Random]:
    _ = yield from settled(Ok(first)) >> step
    before = children(first.main)
    ended = yield from (settled(Ok(second)) >> step).exited()
    after = children(first.main)
    healthy = settled(Ok(first.main)) >> worker_pid

    def in_worker(pid: int) -> bool:
        return pid != first.main

    pid = yield from healthy.repeated(WARMING, until=in_worker)
    (raised_in,) = (
        process for number, process in calls(first) if number == second.number
    )
    kept = after == before and pid == raised_in
    later = Place.IN_PLACE if pid == first.main else Place.MOVED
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


@final
@record
class MissingModuleRecovery:
    module: str | None
    first: Place
    second: Place


@do
def after_missing_module(
    step: Callable[[int], int], *, main: int
) -> Steps[MissingModuleRecovery, Never, Random]:
    unavailable = settled(Ok(main)) >> step
    _ = yield from unavailable
    match (yield from unavailable.exited()):
        case Defect(
            exception=Exception(__cause__=ModuleNotFoundError(name=module))
        ):
            observed = module
        case _:
            observed = None
    healthy = settled(Ok(main)) >> where
    first = yield from healthy
    second = yield from healthy
    return MissingModuleRecovery(module=observed, first=first, second=second)


def missing_module_report(folder: Path, *, step: Callable[[int], int]) -> str:
    (folder / "tests" / "parent_only_steps.py").unlink()
    main = getpid()
    flow = warmed(after_missing_module(step, main=main), main=main)
    return repr(run(flow.exited(), core_limit=CORE_LIMIT).value)


def encoded[T](found: T, *, schema: TypeForm[T]) -> str:
    text = Ok(found) >> encode(Json(schema)) > run
    assert isinstance(text, Ok)
    return text.value


def losing_report(
    folder: Path, *, parent_only: Callable[[int], int]
) -> FrozenOrderedDict[str, str]:
    cancelled_call, reaped = cancelled(folder)
    return FrozenOrderedDict((
        *(
            (step.__name__, encoded(stepped(step, folder=folder), schema=Lost))
            for step in (exiting_before, exiting_after, unencodable, malformed)
        ),
        ("cancelled", encoded(cancelled_call, schema=Lost)),
        ("cancelled worker reaped", repr(reaped)),
        ("missing module", missing_module_report(folder, step=parent_only)),
        ("each", each_over_three(folder)),
    ))


def raising_report(folder: Path) -> FrozenOrderedDict[str, str]:
    return FrozenOrderedDict((
        ("generated declared fields", generated_report(folder)),
        *(
            entry
            for step in (
                refusing,
                missing,
                mutated_import,
                mutated_missing,
                slotted_declared,
                declared,
                reduced,
                raised_unpicklable,
                unprintable,
            )
            for entry in (
                (f"raising {step.__name__}", raising(step, folder=folder)),
                (
                    f"raising {step.__name__} in place",
                    raising_in_place(step, folder=folder),
                ),
            )
        ),
    ))


if __name__ == "__main__":
    _, group, folder = argv
    match group:
        case "losing":
            report = losing_report(Path(folder), parent_only=work)
        case "raising":
            report = raising_report(Path(folder))
        case _:
            raise ValueError(group)
    text = Ok(report) >> encode(Json) > run
    assert isinstance(text, Ok)
    _ = stdout.write(text.value)
