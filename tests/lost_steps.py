from collections.abc import Callable, Collection
from errno import ENOENT, ESRCH
from os import _exit, getpid, kill
from pathlib import Path
from signal import SIGKILL, pause
from typing import Final, Never, final, override

from std.collections import FrozenList, FrozenOrderedSet
from std.record import error, record
from std.result import Ok, Result
from tests.moved_steps import WORK, Place, placed, worked
lazy from std.collections import OrderedSequence, OrderedSet

EXIT_STATUS: Final = 42
IN_PLACE_RESULT: Final = 17


@final
@record
class Call:
    number: int
    main: int
    journal: str


@final
class RefusedError(Exception):
    __slots__ = ("code", "source")

    def __init__(self, source: str, code: int) -> None:
        super().__init__(f"{source} refused with {code}")
        self.source: Final = source
        self.code: Final = code


@final
@error
class DeclaredError(Exception):
    path: str
    code: int


@final
@error
class SlottedDeclaredError(Exception):
    __slots__ = ("path",)
    path: str

    @override
    def __str__(self) -> str:
        return self.path


@final
@record
class DeclaredFields:
    path: str
    code: int


@final
@record
class DeclaredCall:
    call: Call
    fields: DeclaredFields


def generated_declared(given: DeclaredCall) -> int:
    _ = journaled(given.call)
    _ = worked(WORK)
    if given.call.number:
        raise DeclaredError(path=given.fields.path, code=given.fields.code)
    return given.call.number


@final
class ReducedError(Exception):
    @override
    def __reduce__(self) -> tuple[type[ReducedError], tuple[object, ...]]:
        return ReducedError, self.args


@final
class UnprintableError(Exception):
    @override
    def __str__(self) -> str:
        raise ValueError


def unreadable() -> Never:
    raise ValueError(Place.IN_PLACE)


@final
@record
class Unreadable:
    @override
    def __reduce__(self) -> tuple[Callable[[], Never], tuple[()]]:
        return unreadable, ()


def children(main: int) -> OrderedSet[int]:
    listed = (
        found.read_text(encoding="ascii").split()
        for found in Path(f"/proc/{main}/task").glob("*/children")
    )
    return FrozenOrderedSet.of(int(pid) for pids in listed for pid in pids)


def state(stat: Path) -> str:
    _, _, rest = stat.read_text(encoding="ascii").rpartition(")")
    found, *_ = rest.split()
    return found


def ended(pid: int) -> bool:
    stat = Path(f"/proc/{pid}/stat")
    return not stat.exists() or state(stat) == "Z"


def killed_until_ended(pids: Collection[int]) -> None:
    for pid in pids:
        kill(pid, SIGKILL)
    while not all(map(ended, pids)):
        pass


def where_run(call: Call) -> Place:
    return placed(getpid(), main=call.main)


def journaled(call: Call) -> Place:
    found = where_run(call)
    with Path(call.journal).open("a", encoding="ascii") as journal:
        _ = journal.write(f"{call.number} {getpid()}\n")
    return found


def calls(call: Call) -> OrderedSequence[tuple[int, int]]:
    lines = Path(call.journal).read_text(encoding="ascii").splitlines()
    return FrozenList.of(
        (int(number), int(pid))
        for number, pid in (line.split() for line in lines)
    )


def journal_entries(call: Call) -> OrderedSequence[tuple[int, Place]]:
    return FrozenList.of(
        (number, placed(pid, main=call.main)) for number, pid in calls(call)
    )


def exiting_before(call: Call) -> int:
    if where_run(call) is Place.MOVED:
        _exit(EXIT_STATUS)
    _ = journaled(call)
    _ = worked(WORK)
    return IN_PLACE_RESULT


def exiting_after(call: Call) -> Result[int, Never]:
    where = journaled(call)
    _ = worked(WORK)
    if where is Place.MOVED:
        _exit(EXIT_STATUS)
    return Ok(IN_PLACE_RESULT)


def unencodable(call: Call) -> int | Callable[[], int]:
    where = journaled(call)
    _ = worked(WORK)
    if where is Place.MOVED:

        def number() -> int:
            return call.number

        return number
    return call.number


def malformed(call: Call) -> int | Unreadable:
    where = journaled(call)
    _ = worked(WORK)
    if where is Place.MOVED:
        return Unreadable()
    return call.number


def raised_unpicklable(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        source = "missing input"
        raise ValueError(number for number in range(1)) from FileNotFoundError(
            source
        )
    return call.number


def held(call: Call) -> int:
    if journaled(call) is Place.MOVED:
        pause()
    _ = worked(WORK)
    return call.number


def refusing(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        raise RefusedError(Path(call.journal).name, call.number)
    return call.number


def missing(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        raise FileNotFoundError(
            ENOENT, "missing", Path(call.journal).name, None, str(call.number)
        )
    return call.number


def declared(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        raise DeclaredError(path=Path(call.journal).name, code=call.number)
    return call.number


def reduced(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        message = f"failure {call.number}"
        raise ReducedError(message)
    return call.number


def unprintable(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        raise UnprintableError
    return call.number


def slotted_declared(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        raise SlottedDeclaredError(path="slotted input.csv")
    return call.number


def mutated_missing(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        failure = FileNotFoundError(ENOENT, "initial", "input.csv")
        failure.errno = ESRCH
        failure.strerror = "updated"
        raise failure
    return call.number


def mutated_import(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    if call.number:
        initial = "initial import diagnostics"
        failure = ModuleNotFoundError(initial, name="input")
        failure.msg = "updated import diagnostics"
        raise failure
    return call.number
