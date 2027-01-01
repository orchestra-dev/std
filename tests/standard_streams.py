from sys import argv
from typing import Final

from std.codec import Json
from std.files import read, write
from std.places import STDERR, STDIN, STDOUT
from std.runtime import exit_status, run
from std.stream import step


@step
def shouted(text: str) -> str:
    return text.upper()


@step
def doubled(count: int) -> int:
    return count * 2


shout: Final = read(str, at=STDIN) >> shouted >> write(str, to=STDOUT)
double: Final = (
    read(Json(int), at=STDIN) >> doubled >> write(Json(int), to=STDOUT)
)
warn: Final = read(bytes, at=STDIN) >> write(bytes, to=STDERR)
programs: Final = {"shout": shout, "double": double, "warn": warn}


if __name__ == "__main__":
    raise SystemExit(exit_status(programs[argv[1]] > run))
