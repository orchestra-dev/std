from collections.abc import Callable, Collection
from errno import ENOENT
from os import _exit, getpid, kill
from pathlib import Path
from signal import SIGKILL, pause
from typing import Final, Never, final, override

from std.collections import FrozenList
from std.record import record
from std.result import Ok, Result
from tests.moved_steps import WORK, Place, placed, worked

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
    def __init__(self, path: str, code: int) -> None:
        super().__init__(f"{path} refused with {code}")
        self.path: Final = path
        self.code: Final = code


def unreadable() -> Never:
    raise ValueError(Place.IN_PLACE)


@final
@record
class Unreadable:
    @override
    def __reduce__(self) -> tuple[Callable[[], Never], tuple[()]]:
        return unreadable, ()


def children(main: int) -> frozenset[int]:
    listed = (
        found.read_text(encoding="ascii").split()
        for found in Path(f"/proc/{main}/task").glob("*/children")
    )
    return frozenset(int(pid) for pids in listed for pid in pids)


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


@final
@record
class Cutting:
    call: Call

    @override
    def __reduce__(self) -> tuple[Callable[[int], int], tuple[int]]:
        killed_until_ended(children(self.call.main))
        return int, (self.call.number,)


def where_run(call: Call) -> Place:
    return placed(getpid(), main=call.main)


def journaled(call: Call) -> Place:
    found = where_run(call)
    with Path(call.journal).open("a", encoding="ascii") as journal:
        _ = journal.write(f"{call.number} {getpid()}\n")
    return found


def journal_entries(call: Call) -> FrozenList[tuple[int, Place]]:
    lines = Path(call.journal).read_text(encoding="ascii").splitlines()
    return FrozenList(
        (int(number), placed(int(pid), main=call.main))
        for number, pid in (line.split() for line in lines)
    )


def answered(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    return call.number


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
        return lambda: call.number
    return call.number


def malformed(call: Call) -> int | Unreadable:
    where = journaled(call)
    _ = worked(WORK)
    if where is Place.MOVED:
        return Unreadable()
    return call.number


def raised_unpicklable(call: Call) -> int:
    where = journaled(call)
    _ = worked(WORK)
    if where is Place.MOVED:
        raise ValueError(number for number in range(1))
    return call.number


def sent_partly(given: Call | Cutting) -> int:
    match given:
        case Cutting(call=call):
            return answered(call)
        case _:
            return answered(given)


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
        raise FileNotFoundError(ENOENT, "missing", Path(call.journal).name)
    return call.number
