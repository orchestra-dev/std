from os import getpid
from sys import stdout
from typing import Final, Never

from std.effect import each, settled
from std.result import Ok, Result
from std.runtime import run
from tests.moved_steps import Place, where_quickly, worked

SLOW_WORK: Final = 12_000_000
INPUTS: Final = 8


def where_slowly(main: int) -> Result[Place, Never]:
    _ = worked(SLOW_WORK)
    return Ok(where_quickly(main))


if __name__ == "__main__":
    given = (getpid(),) * INPUTS
    found = run(settled(Ok(given)) >> each(where_slowly))
    _ = stdout.write(repr(found))
