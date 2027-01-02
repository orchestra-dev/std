from sys import argv
from typing import Final

from std.codec import Json
from std.effect import Effect
from std.files import In, Out
from std.places import STDERR, STDIN, STDOUT, Sink
from std.runtime import exit_status, run
from std.schema import Malformed
from std.stream import step


@step
def shouted(text: str) -> str:
    return text.upper()


@step
def doubled(count: int) -> int:
    return count * 2


shout: Final = In(STDIN, str) >> shouted >> Out(STDOUT, str)
double: Final = In(STDIN, Json(int)) >> doubled >> Out(STDOUT, Json(int))
warn: Final = In(STDIN, bytes) >> Out(STDERR, bytes)


def program(name: str, /) -> Effect[Sink, OSError | Malformed]:
    match name:
        case "shout":
            return shout
        case "double":
            return double
        case _:
            return warn


if __name__ == "__main__":
    _, chosen = argv
    raise SystemExit(exit_status(program(chosen) > run))
