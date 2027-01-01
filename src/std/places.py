import sys
from collections.abc import Callable
from functools import partial
from typing import Final, final

from std import blocking
from std.effect import Effect
from std.record import stateful


@final
@stateful
class Source:
    name: str
    take: Callable[[], Effect[bytes, OSError]]


@final
@stateful
class Sink:
    name: str
    give: Callable[[bytes], Effect[None, OSError]]


def _drained() -> bytes:
    return sys.stdin.buffer.read()


def _taken() -> Effect[bytes, OSError]:
    return blocking.call(_drained, catching=OSError)


def _poured(data: bytes, /, *, error: bool) -> None:
    stream = (sys.stderr if error else sys.stdout).buffer
    _ = stream.write(data)
    _ = stream.flush()


def _given(data: bytes, /, *, error: bool) -> Effect[None, OSError]:
    return blocking.call(partial(_poured, data, error=error), catching=OSError)


STDIN: Final = Source(name="standard input", take=_taken)
STDOUT: Final = Sink(name="standard output", give=partial(_given, error=False))
STDERR: Final = Sink(name="standard error", give=partial(_given, error=True))
