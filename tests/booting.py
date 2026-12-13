from os import getpid
from sys import stdout
from typing import Never

from std.effect import each, settled
from std.result import Ok, Result
from std.runtime import run
from tests.moved_steps import Where, where_slowly


def where_slowly_as_result(main: int) -> Result[Where, Never]:
    return Ok(where_slowly(main))


if __name__ == "__main__":
    given = (getpid(),) * 6
    found = run(settled(Ok(given)) >> each(where_slowly_as_result))
    _ = stdout.write(repr(found))
