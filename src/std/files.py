import os
import sys
from enum import Enum, auto
from errno import EIO
from functools import partial
from os import (
    O_CREAT,
    O_RDWR,
    DirEntry,
    close,
    rename,
    scandir,
    stat_result,
)
from os.path import ALLOW_MISSING, realpath
from pathlib import Path
from shutil import rmtree
from stat import S_ISDIR, S_ISREG
from tempfile import mkdtemp
from typing import (
    Final,
    Literal,
    Never,
    assert_never,
    cast,
    final,
    overload,
    override,
)
lazy from collections.abc import (
    AsyncGenerator,
    Callable,
    Iterator,
    Mapping,
    Sequence,
)
lazy from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
lazy from io import BufferedReader

from std import _file_publication, _scope, _subscription, blocking
from std._steps import NeedsBody, require_step
from std._trips import observing
from std.capabilities import Capability, Derived, Provider, capability, retry
from std.codec import Utf8
from std.collections import FrozenList
from std.effect import (
    Effect,
    Ending,
    Environment,
    Scope,
    Steps,
    do,
    entered,
    settled,
)
from std.record import record, stateful
from std.result import Err, Ok, Result
from std.schedule import Spaced
from std.schema import Located, Malformed, to_bytes
from std.stream import (
    Pipeline,
    Receiving,
    Stream,
    stream,
    streamed,
)


@final
@record
class Held:
    path: Path


_wait_for_lock: Final = retry(on=Held)[Spaced(seconds=0.05)]


def _tried(
    descriptor: int, *, path: Path, shared: bool
) -> Result[None, Held | OSError]:
    mode = LOCK_SH if shared else LOCK_EX
    try:
        flock(descriptor, mode | LOCK_NB)
    except BlockingIOError:
        return Err(Held(path=path))
    except OSError as error:
        return Err(error)
    return Ok(None)


def _opened_lock(path: Path, *, shared: bool) -> Result[int, Held | OSError]:
    descriptor = os.open(path, O_RDWR | O_CREAT, 0o644)
    match _tried(descriptor, path=path, shared=shared):
        case Ok():
            return Ok(descriptor)
        case failure:
            close(descriptor)
            return Err(failure.error)


def _closed_lock(descriptor: int, _: Ending) -> Effect[None, Never]:
    return blocking.call(partial(close, descriptor))


@final
@stateful
class _Lock:
    owner: object


@do
def _lock(
    path: Path, /, *, shared: bool, wait: bool
) -> Steps[_Lock, Held | OSError, Scope]:
    if wait:
        opened = blocking.call(
            partial(os.open, path, O_RDWR | O_CREAT, 0o644), catching=OSError
        )
        descriptor = yield from opened.released(by=_closed_lock)
        yield from _wait_for_lock(
            Effect(partial(_tried, descriptor, path=path, shared=shared))
        )
    else:
        tried = blocking.call(
            partial(_opened_lock, path, shared=shared), catching=OSError
        )
        yield from tried.released(by=_closed_lock)
    return _Lock(owner=_scope.current_scope.get().identity)


def exclusive(
    *, wait: bool = True
) -> Pipeline[Path, _Lock, Held | OSError, Scope]:
    return Pipeline(partial(_lock, shared=False, wait=wait))


def shared(
    *, wait: bool = True
) -> Pipeline[Path, _Lock, Held | OSError, Scope]:
    return Pipeline(partial(_lock, shared=True, wait=wait))


def with_suffix(suffix: str, /) -> Pipeline[Path, Path]:
    return Pipeline(partial(Path.with_suffix, suffix=suffix))


@final
class _ExpectedLockError(TypeError):
    @override
    def __str__(self) -> str:
        return "locked requires shared() or exclusive() in this scope."


def _checked_lock(found: object) -> Ok[_Lock]:
    if (
        isinstance(found, _Lock)
        and found.owner is _scope.current_scope.get().identity
    ):
        return Ok(found)
    raise _ExpectedLockError


def _current_lock(found: object) -> Effect[_Lock]:
    return Effect(partial(_checked_lock, found))


@final
class _Locking:
    _locks: Final = capability(_Lock)

    @overload
    def __getitem__[E, R = Never](
        self, acquire: Effect[_Lock, E, Scope | R]
    ) -> Provider[Capability[_Lock, _Lock], E, R]: ...

    @overload
    def __getitem__[A, E, R = Never](
        self,
        acquire: Callable[[A], Effect[_Lock, E, Scope | R]]
        | Pipeline[A, _Lock, E, Scope | R],
    ) -> Derived[A, Capability[_Lock, _Lock], E, R]: ...

    def __getitem__[A, E, R = Never](
        self,
        acquire: Effect[_Lock, E, Scope | R]
        | Callable[[A], Effect[_Lock, E, Scope | R]]
        | Pipeline[A, _Lock, E, Scope | R],
    ) -> (
        Provider[Capability[_Lock, _Lock], E, R]
        | Derived[A, Capability[_Lock, _Lock], E, R]
    ):
        match acquire:
            case Effect():
                return self._locks.built_by(acquire >> _current_lock)
            case Pipeline():
                return self._locks[acquire >> _current_lock]
            case _:
                require_step(acquire, Pipeline)
                return self._locks[Pipeline(acquire) >> _current_lock]


locked: Final = _Locking()


def _allocated(inside: Path | None, /, *, prefix: str) -> Effect[Path, OSError]:
    def make() -> Path:
        return Path(mkdtemp(prefix=prefix, dir=inside))

    return blocking.call(make, catching=OSError)


def _temporary_root(environment: Mapping[str, str]) -> Path | None:
    parent = environment.get("TMPDIR")
    return Path(parent) if parent else None


@overload
def allocate_directory(
    *, prefix: str = "std-", inside: Path
) -> Effect[Path, OSError]: ...


@overload
def allocate_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError, Environment]: ...


def allocate_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError, Environment]:
    if inside is not None:
        return _allocated(inside, prefix=prefix)
    return (
        Environment.need()
        >> _temporary_root
        >> partial(_allocated, prefix=prefix)
    )


def _removed_directory(path: Path, _: Ending) -> Effect[None]:
    return blocking.call(partial(rmtree, path, ignore_errors=True))


@overload
def temp_directory(
    *, prefix: str = "std-", inside: Path
) -> Effect[Path, OSError, Scope]: ...


@overload
def temp_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError, Scope | Environment]: ...


def temp_directory(
    *, prefix: str = "std-", inside: Path | None = None
) -> Effect[Path, OSError, Scope | Environment]:
    return allocate_directory(prefix=prefix, inside=inside).released(
        by=_removed_directory
    )


def renamed(path: Path, /, *, to: Path) -> Effect[None, OSError]:
    return blocking.call(partial(rename, path, to), catching=OSError)


def _unlinked(path: Path, /) -> None:
    path.unlink()


unlinked: Final = Pipeline(blocking.stage(_unlinked, catching=OSError))


def _ensured_directory(path: Path, /) -> None:
    path.mkdir(parents=True, exist_ok=True)


ensured_directory: Final = Pipeline(
    blocking.stage(_ensured_directory, catching=OSError)
)


def _resolved_path(path: Path, /) -> Path:
    return Path(realpath(path, strict=ALLOW_MISSING))


resolved_path: Final = Pipeline(observing(_resolved_path, catching=OSError))


class FileKind(Enum):
    REGULAR = auto()
    DIRECTORY = auto()
    OTHER = auto()


def _file_stat(path: Path, /) -> stat_result:
    return path.stat()


def _link_stat(path: Path, /) -> stat_result:
    return path.lstat()


file_stat: Final = Pipeline(observing(_file_stat, catching=OSError))
link_stat: Final = Pipeline(observing(_link_stat, catching=OSError))


def _kind(info: stat_result) -> FileKind:
    if S_ISREG(info.st_mode):
        return FileKind.REGULAR
    if S_ISDIR(info.st_mode):
        return FileKind.DIRECTORY
    return FileKind.OTHER


def _size(info: stat_result) -> int:
    return info.st_size


file_kind: Final = file_stat >> _kind
file_size: Final = file_stat >> _size


def _read_bytes(path: Path, /) -> bytes:
    return Located(path.read_bytes(), origin=str(path))


def _append(path: Path, data: bytes) -> None:
    with path.open("ab", buffering=0) as handle:
        if handle.write(data) != len(data):
            raise OSError(EIO, "short append", path)


type _Mode = Literal["append", "exclusive", "replace"]


def _write_bytes(
    target: Path, data: bytes, /, *, mode: _Mode
) -> Effect[None, OSError]:
    match mode:
        case "append":
            return blocking.call(
                partial(_append, target, data), catching=OSError
            )
        case "exclusive" | "replace":
            return blocking.call(
                partial(
                    _file_publication.publish_bytes,
                    target,
                    data,
                    exclusive=mode == "exclusive",
                ),
                catching=OSError,
            )
        case _:
            assert_never(mode)


def _stored(
    value: bytes | str, /, *, to: Path, mode: _Mode
) -> Effect[bytes | str, OSError | Malformed]:
    return (
        settled(
            to_bytes(value).failing_as(partial(Malformed.at, origin=str(to)))
        )
        >> partial(_write_bytes, to, mode=mode)
        >> partial(_kept, value=value)
    )


def _kept[T](_: None, /, *, value: T) -> Ok[T]:
    return Ok(value)


def _converted[A, T](
    data: A,
    /,
    *,
    origin: str,
    convert: Callable[[A], Result[T, Malformed]],
) -> Result[T, Malformed]:
    return convert(data).failing_as(partial(Malformed.at, origin=origin))


_block_size: Final = 1 << 16


@final
class _FileLines:
    __slots__: Sequence[str] = ("_after_cr", "_offset", "_path", "_pending")

    def __init__(self, path: Path) -> None:
        self._path: Final = path
        self._pending: Final = bytearray()
        self._offset: int = 0
        self._after_cr: bool = False

    def _decoded(self) -> Result[str, Malformed]:
        data = bytes(self._pending)
        self._pending.clear()
        start = self._offset
        self._offset += len(data)
        return _converted(
            data.removesuffix(b"\n").removesuffix(b"\r"),
            origin=str(self._path),
            convert=partial(Utf8.parse, offset=start),
        )

    def feed(self, block: bytes) -> Iterator[Result[str, Malformed]]:
        skip = self._after_cr and block.startswith(b"\n")
        self._after_cr = block.endswith(b"\r")
        self._offset += int(skip)
        for part in block[int(skip) :].splitlines(keepends=True):
            self._pending.extend(part)
            if part.endswith((b"\n", b"\r")):
                yield self._decoded()

    def finish(self) -> Iterator[Result[str, Malformed]]:
        if self._pending:
            yield self._decoded()


@stream
async def _lines(
    file: BufferedReader, *, path: Path, block_size: int
) -> AsyncGenerator[Result[str, OSError | Malformed]]:
    read_block = blocking.call(
        partial(file.read1, block_size), catching=OSError
    )
    lines = _FileLines(path)
    while isinstance(block := await read_block, Ok) and block.value:
        for line in lines.feed(block.value):
            yield line
    if isinstance(block, Err):
        yield Err(block.error)
        return
    for last in lines.finish():
        yield last


def file_lines(
    path: Path, /, *, block_size: int = _block_size
) -> Stream[str, OSError | Malformed]:
    def opened() -> BufferedReader:
        return path.open("rb")

    file = entered(opened, catching=OSError)
    size = block_size if block_size > 0 else _block_size
    lines = streamed(file) >> partial(_lines, path=path, block_size=size)
    return Stream(_subscription.in_scope(lines.subscribed))


read: Final = Pipeline(observing(_read_bytes, catching=OSError))


def _loaded(path: Path, /) -> Effect[bytes, OSError]:
    return path >> read


@final
class _ExpectedPathError(TypeError):
    def __init__(self, resource: str, /) -> None:
        super().__init__(resource)
        self._resource: Final = resource

    @override
    def __str__(self) -> str:
        return f"{self._resource} requires a Path."


def _file_place(place: object, /, *, resource: str) -> Path:
    match place:
        case Path():
            return place
        case _:
            raise _ExpectedPathError(resource)


class _OnDisk(Effect[bytes, OSError], Receiving[OSError]):
    def __init__(self, path: Path, /, *, mode: _Mode, resource: str) -> None:
        place = _file_place(path, resource=resource)
        super().__init__(partial(_loaded, place))
        self._receiver: Final = Pipeline(partial(_stored, to=place, mode=mode))

    @override
    def receiver(
        self,
    ) -> Pipeline[bytes | str, bytes | str, OSError | Malformed]:
        return self._receiver


@final
class File(_OnDisk):
    def __init__(self, path: Path, /) -> None:
        super().__init__(path, mode="replace", resource="File")


@final
class Log(_OnDisk):
    def __init__(self, path: Path, /) -> None:
        super().__init__(path, mode="append", resource="Log")


@final
class New(_OnDisk):
    def __init__(self, path: Path, /) -> None:
        super().__init__(path, mode="exclusive", resource="New")


def _drained() -> bytes:
    return Located(sys.stdin.buffer.read(), origin="standard input")


def _poured(data: bytes, /, *, error: bool) -> None:
    stream = (sys.stderr if error else sys.stdout).buffer
    _ = stream.write(data)
    _ = stream.flush()


def _sent(data: bytes, /, *, error: bool) -> Effect[None, OSError]:
    return blocking.call(partial(_poured, data, error=error), catching=OSError)


def _given(
    value: bytes | str, /, *, error: bool
) -> Effect[bytes | str, OSError | Malformed]:
    return (
        settled(to_bytes(value))
        >> partial(_sent, error=error)
        >> partial(_kept, value=value)
    )


@final
class _Standard(Receiving[OSError]):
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


@final
@record
class _Listing:
    files: FrozenList[Path]
    folders: FrozenList[Path]


def _is_folder(entry: DirEntry[str], /) -> bool:
    return entry.is_dir(follow_symlinks=False)


def _listing(folder: Path, /) -> _Listing:
    with scandir(folder) as entries:
        found = FrozenList(sorted(entries, key=_entry_name))
    return _Listing(
        files=FrozenList(
            Path(entry.path) for entry in found if not _is_folder(entry)
        ),
        folders=FrozenList(
            Path(entry.path) for entry in found if _is_folder(entry)
        ),
    )


def _entry_name(entry: DirEntry[str], /) -> str:
    return entry.name


async def _walked(folder: Path, /) -> AsyncGenerator[Result[Path, OSError]]:
    listed = await blocking.call(partial(_listing, folder), catching=OSError)
    if isinstance(listed, Err):
        yield Err(listed.error)
        return
    for file in listed.value.files:
        yield Ok(file)
    for below in listed.value.folders:
        async for item in _walked(below):
            yield item
            if isinstance(item, Err):
                return


files_under: Final = stream(_walked)


@overload
def optional[B, E, R](step: Effect[B, E, R], /) -> Effect[B | None, E, R]: ...


@overload
def optional[A, B, E, R](
    step: Pipeline[A, B, E, R], /
) -> Pipeline[A, B | None, E, R]: ...


def optional[A, B, E, R](
    step: Pipeline[A, B, E, R] | Effect[B, E, R], /
) -> Pipeline[A, B | None, E, R] | Effect[B | None, E, R]:
    return step.on(FileNotFoundError) | Ok(None)


@NeedsBody.register
@final
@stateful
class _Publication[A, T, E, R]:
    writer: Pipeline[A, T, E, Scope | R]

    @overload
    def __call__[B, F = Never](
        self,
        body: Callable[[T], Effect[B, F, Scope]] | Pipeline[T, B, F, Scope],
        /,
    ) -> Pipeline[A, B, E | F, R]: ...

    @overload
    def __call__[B, F = Never, S = Never](
        self,
        body: Callable[[T], Effect[B, F, Scope | S]]
        | Pipeline[T, B, F, Scope | S],
        /,
    ) -> Pipeline[A, B, E | F, R | S]: ...

    @overload
    def __call__[B, F = Never](
        self, body: Callable[[T], Result[B, F] | B], /
    ) -> Pipeline[A, B, E | F, R]: ...

    def __call__[B, F = Never, S = Never](
        self,
        body: Callable[[T], Effect[B, F, Scope | S] | Result[B, F] | B]
        | Pipeline[T, B, F, Scope | S],
        /,
    ) -> Pipeline[A, B, E | F, R | S]:
        require_step(body, Pipeline)
        checked = self.writer >> body

        def within(source: A) -> Effect[B, E | F, R | S]:
            return _subscription.effect_scope(Ok(source) >> checked)

        return Pipeline(within)


@final
class _ExpectedWriterError(TypeError):
    @override
    def __str__(self) -> str:
        return "Supply a resource or a pipeline that ends in one."


def _writer[A, T, E, R](writer: object, /) -> Pipeline[A, T, E, R]:
    match writer:
        case Pipeline():
            return cast("Pipeline[A, T, E, R]", writer)
        case _OnDisk():
            return cast("Pipeline[A, T, E, R]", writer.receiver())
        case _:
            raise _ExpectedWriterError


@final
class _Published:
    @overload
    def __getitem__(
        self, writer: File | Log | New, /
    ) -> _Publication[bytes | str, bytes | str, OSError | Malformed, Never]: ...

    @overload
    def __getitem__[A, T, E](
        self, writer: Pipeline[A, T, E, Scope], /
    ) -> _Publication[A, T, E, Never]: ...

    @overload
    def __getitem__[A, T, E, R](
        self, writer: Pipeline[A, T, E, Scope | R], /
    ) -> _Publication[A, T, E, R]: ...

    def __getitem__[A, T, E, R](
        self, writer: Pipeline[A, T, E, Scope | R] | File | Log | New, /
    ) -> _Publication[A, T, E, R]:
        return _Publication(writer=_writer(writer))


published: Final = _Published()
