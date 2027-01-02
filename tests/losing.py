from collections.abc import Callable, Sequence
from os import getpid
from pathlib import Path
from sys import argv, stdout
from typing import Final, Literal, Never, TypeForm, final

from std import _subscription
from std.codec import Json, encode
from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import NoMatch
from std.effect import (
    Effect,
    Exit,
    Scope,
    Steps,
    collected,
    do,
    settled,
)
from std.record import record
from std.result import Defect, Ok, raised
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
from tests.moved_steps import Place, where
from tests.placing import held_worker, warmed, worker_placement, worker_process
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
    worker: Literal["kept", "replaced"]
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


def declared_failure(given: DeclaredCall) -> Effect[DeclaredFields]:
    ready = settled(Ok(given))
    return (ready >> generated_declared).exited() >> failure_fields


@do
def generated_observations(
    expected: Sequence[DeclaredFields],
    *,
    journal: Path,
) -> Steps[FrozenList[DeclaredFields], Never]:
    sample = DeclaredCall(
        call=call(0, journal=journal), fields=DeclaredFields(path="", code=0)
    )
    _ = yield from settled(Ok(sample)) >> generated_declared
    observed = yield from collected(
        (
            declared_failure(
                DeclaredCall(call=call(number, journal=journal), fields=fields)
            )
            for number, fields in enumerate(expected, start=1)
        ),
        at_once=1,
    )
    return observed


def generated_report(folder: Path) -> str:
    expected = FrozenList.of(
        DeclaredFields(
            path=f"input-{number * number}.csv", code=100 - number * 31
        )
        for number in range(12)
    )
    local_journal = folder / "generated-local"
    moved_journal = folder / "generated-moved"
    main = getpid()
    local = (
        generated_observations(expected, journal=local_journal)
        > run(core_limit=1)
    ).value
    flow = warmed(
        generated_observations(expected, journal=moved_journal), main=main
    )
    moved = raised(flow > run(core_limit=CORE_LIMIT))
    local_call = call(0, journal=local_journal)
    moved_call = call(0, journal=moved_journal)
    report = GeneratedReport(
        expected=expected,
        local=local,
        moved=moved,
        main=main,
        local_journal=FrozenList.of(calls(local_call)),
        moved_journal=FrozenList.of(calls(moved_call)),
    )
    return encoded(report, schema=GeneratedReport)


def call(number: int, *, journal: Path) -> Call:
    return Call(number=number, main=getpid(), journal=str(journal))


@do
def cancelled_after_start(call: Call) -> Steps[int, NoMatch, Scope]:
    worker = yield from held_worker(call)
    yield from worker.interrupted()
    return -1


@do
def lost[T, E](
    lost_call: Effect[T, E],
    *,
    first: Effect[object, Never],
    given: Call,
) -> Steps[Lost, NoMatch]:
    _ = yield from first
    ended = yield from lost_call.exited()
    later = yield from given.main >> worker_placement
    return Lost(
        ended=repr(ended),
        journal=FrozenList.of(journal_entries(given)),
        later=later,
    )


def stepped[T](step: Callable[[Call], T], *, folder: Path) -> Lost:
    first = call(0, journal=folder / step.__name__)
    second = call(1, journal=folder / step.__name__)
    flow = lost(
        settled(Ok(second)) >> step,
        first=settled(Ok(first)) >> step,
        given=first,
    )
    return raised(warmed(flow, main=first.main) > run(core_limit=CORE_LIMIT))


def cancelled(folder: Path) -> tuple[Lost, bool]:
    first = call(0, journal=folder / "held")
    second = call(1, journal=folder / "held")
    scope = _subscription.effect_scope(cancelled_after_start(second))
    flow = lost(
        scope,
        first=settled(Ok(first)) >> held,
        given=first,
    )
    result = raised(warmed(flow, main=first.main) > run(core_limit=CORE_LIMIT))
    [(_, worker)] = (
        (number, pid) for number, pid in calls(first) if number == 1
    )
    return result, lost_steps.ended(worker)


def each_over_three(folder: Path) -> str:
    first = call(0, journal=folder / "each")
    calls = FrozenList.of(
        call(number, journal=folder / "each") for number in range(INPUTS)
    )
    flow = (Ok(calls) >> each(exiting_after, at_once=INPUTS)).exited()
    found = warmed(flow, main=getpid()) > run(core_limit=CORE_LIMIT)
    counted = FrozenList.of(number for number, _ in journal_entries(first))
    once = all(counted.count(number) <= 1 for number in range(INPUTS))
    return repr((found, once))


def described(ended: Exit[int, Never]) -> str:
    match ended:
        case Defect(exception=RefusedError(source=path, code=code) as refused):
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
    step: Callable[[Call], int],
    *,
    first: Call,
    second: Call,
) -> Steps[Raising, NoMatch]:
    _ = yield from settled(Ok(first)) >> step
    before = children(first.main)
    ended = yield from (settled(Ok(second)) >> step).exited()
    after = children(first.main)
    pid = yield from first.main >> worker_process
    [raised_in] = (
        process for number, process in calls(first) if number == second.number
    )
    worker = "kept" if after == before and pid == raised_in else "replaced"
    later = Place.IN_PLACE if pid == first.main else Place.MOVED
    return Raising(
        raised=described(ended),
        journal=FrozenList.of(journal_entries(first)),
        worker=worker,
        later=later,
    )


def raising(step: Callable[[Call], int], *, folder: Path) -> str:
    first = call(0, journal=folder / step.__name__)
    second = call(1, journal=folder / step.__name__)
    flow = raised_after(step, first=first, second=second)
    found = raised(warmed(flow, main=first.main) > run(core_limit=CORE_LIMIT))
    return encoded(found, schema=Raising)


def raising_in_place(step: Callable[[Call], int], *, folder: Path) -> str:
    second = call(1, journal=folder / step.__name__)
    flow = (settled(Ok(second)) >> step).exited()
    return described((flow > run(core_limit=1)).value)


@final
@record
class MissingModuleRecovery:
    module: str
    first: Place
    second: Place


def missing_module(ended: Exit[int, Never]) -> str:
    match ended:
        case Defect(
            exception=Exception(
                __cause__=ModuleNotFoundError(name=str() as module)
            )
        ):
            return module
        case _:
            raise AssertionError(repr(ended))


@do
def after_missing_module(
    step: Callable[[int], int],
    *,
    main: int,
) -> Steps[MissingModuleRecovery, Never]:
    unavailable = settled(Ok(main)) >> step
    _ = yield from unavailable
    observed = missing_module((yield from unavailable.exited()))
    healthy = settled(Ok(main)) >> where
    first = yield from healthy
    second = yield from healthy
    return MissingModuleRecovery(module=observed, first=first, second=second)


def missing_module_report(folder: Path, *, step: Callable[[int], int]) -> str:
    (folder / "tests" / "parent_only_steps.py").unlink()
    main = getpid()
    flow = warmed(after_missing_module(step, main=main), main=main)
    return repr((flow.exited() > run(core_limit=CORE_LIMIT)).value)


def encoded[T](found: T, *, schema: TypeForm[T]) -> str:
    text = Ok(found) >> encode(Json(schema)) > run
    assert isinstance(text, Ok)
    return text.value


def losing_report(
    folder: Path,
    *,
    parent_only: Callable[[int], int],
) -> FrozenOrderedDict[str, str]:
    cancelled_call, reaped = cancelled(folder)
    return FrozenOrderedDict(
        *(
            (step.__name__, encoded(stepped(step, folder=folder), schema=Lost))
            for step in (exiting_before, exiting_after, unencodable, malformed)
        ),
        ("cancelled", encoded(cancelled_call, schema=Lost)),
        ("cancelled worker reaped", repr(reaped)),
        ("missing module", missing_module_report(folder, step=parent_only)),
        ("each", each_over_three(folder)),
    )


def raising_report(folder: Path) -> FrozenOrderedDict[str, str]:
    return FrozenOrderedDict(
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
    )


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
