from os import getpid

import __main__
from tests.moved_steps import Where, worked

if __main__.__name__ != "__main__":
    raise ImportError(name=__name__)


def where_imported_here(main: int) -> Where:
    _ = worked(200_000)
    return "moved" if getpid() != main else "in place"
