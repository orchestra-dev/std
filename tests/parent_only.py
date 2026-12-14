import __main__
from tests.lost_steps import Call, journaled
from tests.moved_steps import WORK, Place, where_quickly, worked

if __main__.__name__ != "__main__":
    raise ImportError(name=__name__)


def where_imported_here(main: int) -> Place:
    _ = worked(WORK)
    return where_quickly(main)


def refused_here(call: Call) -> int:
    _ = journaled(call)
    _ = worked(WORK)
    return call.number
