from collections.abc import Iterable, Sequence
from hashlib import sha256
from os import PathLike, fspath
from typing import Final, final

from std.stream import step


@final
class Digest(str):
    __slots__: Sequence[str] = ()


type Part = bytes | str | PathLike[str]
_SIZE: Final = 8


def _framed(part: Part, /) -> bytes:
    data = part if isinstance(part, bytes) else fspath(part).encode()
    return len(data).to_bytes(_SIZE) + data


def _parts(item: Part | tuple[Part, ...], /) -> tuple[Part, ...]:
    return item if isinstance(item, tuple) else (item,)


@step
def digest_of(data: bytes) -> Digest:
    return Digest(sha256(data).hexdigest())


@final
class Digested:
    def __rxor__(self, source: Iterable[Part | tuple[Part, ...]], /) -> Digest:
        return self.reduced(source)

    @staticmethod
    def reduced(items: Iterable[Part | tuple[Part, ...]], /) -> Digest:
        whole = sha256()
        for item in items:
            parts = _parts(item)
            whole.update(len(parts).to_bytes(_SIZE))
            for part in parts:
                whole.update(_framed(part))
        return Digest(whole.hexdigest())


def digested() -> Digested:
    return Digested()
