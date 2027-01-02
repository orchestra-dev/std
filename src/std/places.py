import sys
from functools import partial
from typing import Final, final, override

from std import blocking
from std.effect import Effect, settled
from std.result import Ok
from std.schema import Located, Malformed, to_bytes
from std.stream import Pipeline, Receiving


def _drained() -> bytes:
    return Located(sys.stdin.buffer.read(), origin="standard input")


def _poured(data: bytes, /, *, error: bool) -> None:
    stream = (sys.stderr if error else sys.stdout).buffer
    _ = stream.write(data)
    _ = stream.flush()


def _sent(data: bytes, /, *, error: bool) -> Effect[None, OSError]:
    return blocking.call(partial(_poured, data, error=error), catching=OSError)


def _kept[T](_: None, /, *, value: T) -> Ok[T]:
    return Ok(value)


def _given(
    value: bytes | str, /, *, error: bool
) -> Effect[bytes | str, OSError | Malformed]:
    return (
        settled(to_bytes(value))
        >> partial(_sent, error=error)
        >> partial(_kept, value=value)
    )


@final
class _Standard(Receiving[bytes | str, OSError | Malformed]):
    def __init__(self, *, error: bool) -> None:
        self._receiver: Final = Pipeline(partial(_given, error=error))

    @override
    def receiver(
        self,
    ) -> Pipeline[bytes | str, bytes | str, OSError | Malformed]:
        return self._receiver


STDIN: Final = blocking.call(_drained, catching=OSError)
STDOUT: Final = _Standard(error=False)
STDERR: Final = _Standard(error=True)
