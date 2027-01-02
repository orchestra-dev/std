from sys import argv
from typing import Final

from std.codec import Json, decode, encode, text
from std.effect import Effect
from std.places import STDERR, STDIN, STDOUT
from std.runtime import exit_status, run
from std.schema import Malformed
from std.stream import step


@step
def shouted(text: str) -> str:
    return text.upper()


@step
def doubled(count: int) -> int:
    return count * 2


shout: Final = STDIN >> text >> shouted >> STDOUT
double: Final = (
    STDIN >> decode(Json(int)) >> doubled >> encode(Json(int)) >> STDOUT
)
warn: Final = STDIN >> STDERR


def program(name: str, /) -> Effect[bytes | str, OSError | Malformed]:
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
