import os
import sys
from enum import Enum, auto
from errno import EIO, ENOTDIR
from functools import partial
from os import (
    O_CREAT,
    O_RDONLY,
    O_RDWR,
    DirEntry,
    close,
    scandir,
    stat_result,
    strerror,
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
from std.codec import Utf8, decode
from std.collections import FrozenList
from std.consumers import ordered
from std.effect import (
    Effect,
    Ending,
    Environment,
    Scope,
    Steps,
    do,
    entered,
)
from std.record import record, stateful
from std.result import Err, Ok, Result
from std.schedule import Spaced
from std.schema import Malformed
from std.stream import (
    Pipeline,
    Resource,
    Stream,
    kept,
    stream,
    streamed,
)


@record
class Held:
    path: Path


_repeated: Final = retry(on=Held)[Spaced(seconds=0.05)]


def _unended(held: Held) -> Never:
    raise AssertionError(held)


@overload
def waiting[T, E = Never, R = Never](
    attempt: Effect[T, Held | E, R],
    /,
) -> Effect[T, E, R]: ...


@overload
def waiting[A, T, E = Never, R = Never](
    attempt: Pipeline[A, T, Held | E, R],
    /,
) -> Pipeline[A, T, E, R]: ...


def waiting[A, T, E, R](
    attempt: Effect[T, Held | E, R] | Pipeline[A, T, Held | E, R],
    /,
) -> Effect[T, E, R] | Pipeline[A, T, E, R]:
    match attempt:
        case Effect():
            return cast(
                "Effect[T, E, R]", _repeated(attempt).on(Held) | _unended
            )
        case _:
            require_step(attempt, Pipeline)
            return cast(
                "Pipeline[A, T, E, R]", _repeated(attempt).on(Held) | _unended
            )


def _tried(
    descriptor: int,
    *,
    path: Path,
    shared: bool,
) -> Result[None, Held | OSError]:
    mode = LOCK_SH if shared else LOCK_EX
    try:
        flock(descriptor, mode | LOCK_NB)
    except BlockingIOError:
        return Err(Held(path=path))
    except OSError as error:
        return Err(error)
    return Ok(None)


@blocking.step(catching=OSError)
def _opened_lock(path: Path, *, shared: bool) -> Result[int, Held | OSError]:
    access = O_RDONLY if shared else O_RDWR
    descriptor = os.open(path, access | O_CREAT, 0o666)
    match _tried(descriptor, path=path, shared=shared):
        case Ok():
            return Ok(descriptor)
        case failure:
            close(descriptor)
            return Err(failure.error)


_closed: Final = blocking.step(close)


def _closed_lock(descriptor: int, _: Ending) -> Effect[None, Never]:
    return _closed(descriptor)


@stateful
class _Lock:
    owner: object


@do
def _lock(
    path: Path,
    /,
    *,
    shared: bool,
) -> Steps[_Lock, Held | OSError, Scope]:
    tried = path >> _opened_lock(shared=shared)
    yield from tried.released(by=_closed_lock)
    return _Lock(owner=_scope.current_scope.get().identity)


def exclusive() -> Pipeline[Path, _Lock, Held | OSError, Scope]:
    return Pipeline(partial(_lock, shared=False))


def shared() -> Pipeline[Path, _Lock, Held | OSError, Scope]:
    return Pipeline(partial(_lock, shared=True))


def with_suffix(suffix: str, /) -> Pipeline[Path, Path]:
    return Pipeline(partial(Path.with_suffix, suffix=suffix))


@final
class _ExpectedLockError(TypeError):
    @override
    def __str__(self) -> str:
        return "locked requires shared() or exclusive() in this scope."


def _checked_lock(found: object) -> Ok[_Lock]:
    match found:
        case _Lock() if found.owner is _scope.current_scope.get().identity:
            return Ok(found)
        case _:
            raise _ExpectedLockError


def _current_lock(found: object) -> Effect[_Lock]:
    return Effect(partial(_checked_lock, found))


@final
class _Locking:
    _locks: Final = capability(_Lock)

    @overload
    def __getitem__[E, R = Never](
        self,
        acquire: Effect[_Lock, E, Scope | R],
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
    *,
    prefix: str = "std-",
    inside: Path,
) -> Effect[Path, OSError]: ...


@overload
def allocate_directory(
    *,
    prefix: str = "std-",
    inside: Path | None = None,
) -> Effect[Path, OSError, Environment]: ...


def allocate_directory(
    *,
    prefix: str = "std-",
    inside: Path | None = None,
) -> Effect[Path, OSError, Environment]:
    if inside is not None:
        return _allocated(inside, prefix=prefix)
    return (
        Environment.need()
        >> _temporary_root
        >> partial(_allocated, prefix=prefix)
    )


@blocking.step
def _removed_tree(path: Path) -> None:
    rmtree(path, ignore_errors=True)


def _removed_directory(path: Path, _: Ending) -> Effect[None]:
    return path >> _removed_tree


@overload
def temp_directory(
    *,
    prefix: str = "std-",
    inside: Path,
) -> Effect[Path, OSError, Scope]: ...


@overload
def temp_directory(
    *,
    prefix: str = "std-",
    inside: Path | None = None,
) -> Effect[Path, OSError, Scope | Environment]: ...


def temp_directory(
    *,
    prefix: str = "std-",
    inside: Path | None = None,
) -> Effect[Path, OSError, Scope | Environment]:
    return allocate_directory(prefix=prefix, inside=inside).released(
        by=_removed_directory
    )


@blocking.step(catching=OSError)
def _renamed(path: Path, *, to: Path) -> None:
    _ = path.rename(to)


def renamed(path: Path, /, *, to: Path) -> Effect[None, OSError]:
    return path >> _renamed(to=to)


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
    return path.read_bytes()


@blocking.step(catching=OSError)
def _append(path: Path, *, data: bytes) -> None:
    with path.open("ab", buffering=0) as handle:
        if handle.write(data) != len(data):
            raise OSError(EIO, "short append", path)


@blocking.step(catching=OSError)
def _published(path: Path, *, data: bytes, exclusive: bool) -> None:
    _file_publication.publish_bytes(path, data, exclusive=exclusive)


type _Mode = Literal["append", "exclusive", "replace"]


def _write_bytes(
    target: Path,
    data: bytes,
    /,
    *,
    mode: _Mode,
) -> Effect[None, OSError]:
    match mode:
        case "append":
            return target >> _append(data=data)
        case "exclusive" | "replace":
            return target >> _published(
                data=data, exclusive=mode == "exclusive"
            )
        case _:
            assert_never(mode)


def _converted[A, T](
    data: A,
    /,
    *,
    origin: str,
    convert: Callable[[A], Result[T, Malformed]],
) -> Result[T, Malformed]:
    located = partial(Malformed.at, origin=origin)
    return convert(data).failing_as(located)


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
    file: BufferedReader,
    *,
    path: Path,
    block_size: int,
) -> AsyncGenerator[Result[str, OSError | Malformed]]:

    def next_block() -> bytes:
        return file.read1(block_size)

    read_block = blocking.call(next_block, catching=OSError)
    lines = _FileLines(path)
    while isinstance(block := await read_block, Ok) and block.value:
        for line in lines.feed(block.value):
            yield line
    match block:
        case Err(error):
            yield Err(error)
        case _:
            for last in lines.finish():
                yield last


def file_lines(
    path: Path,
    /,
    *,
    block_size: int = _block_size,
) -> Stream[str, OSError | Malformed]:
    def opened() -> BufferedReader:
        return path.open("rb")

    file = entered(opened, catching=OSError)
    size = block_size if block_size > 0 else _block_size
    lines = streamed(file) >> partial(_lines, path=path, block_size=size)
    return Stream(_subscription.in_scope(lines.subscribed))


read: Final = Pipeline(observing(_read_bytes, catching=OSError, origin=str))
text: Final = decode(Utf8)


@final
class _ExpectedPathError(TypeError):
    @override
    def __str__(self) -> str:
        return "File, Log and New require a Path."


@stateful
class _Place:
    mode: _Mode

    def __call__(self, path: Path, /) -> Resource[OSError]:
        place = _file_place(path)
        return Resource(
            receiver=partial(_write_bytes, place, mode=self.mode),
            source=place >> read,
        )


def _file_place(place: object, /) -> Path:
    match place:
        case Path():
            return place
        case _:
            raise _ExpectedPathError


File: Final = _Place(mode="replace")
Log: Final = _Place(mode="append")
New: Final = _Place(mode="exclusive")


def _drained() -> bytes:
    return sys.stdin.buffer.read()


@blocking.step(catching=OSError)
def _poured(data: bytes, /, *, error: bool) -> None:
    stream = (sys.stderr if error else sys.stdout).buffer
    _ = stream.write(data)
    _ = stream.flush()


def _sent(data: bytes, /, *, error: bool) -> Effect[None, OSError]:
    return data >> _poured(error=error)


STDIN: Final = blocking.call(_drained, catching=OSError)
STDOUT: Final = Resource(receiver=partial(_sent, error=False))
STDERR: Final = Resource(receiver=partial(_sent, error=True))


@record
class _Listing:
    files: FrozenList[Path]
    folders: FrozenList[Path]


def _is_folder(entry: DirEntry[str], /) -> bool:
    return entry.is_dir(follow_symlinks=False)


@blocking.step(catching=OSError)
def _listing(folder: Path, /) -> _Listing:
    with scandir(folder) as entries:
        found = FrozenList.of(sorted(entries, key=_entry_name))
    return _Listing(
        files=FrozenList.of(
            Path(entry.path) for entry in found if not _is_folder(entry)
        ),
        folders=FrozenList.of(
            Path(entry.path) for entry in found if _is_folder(entry)
        ),
    )


def _entry_name(entry: DirEntry[str], /) -> str:
    return entry.name


async def _walked(folder: Path, /) -> AsyncGenerator[Result[Path, OSError]]:
    match await (folder >> _listing):
        case Err(error):
            yield Err(error)
            return
        case listed:
            listing = listed.value
    for file in listing.files:
        yield Ok(file)
    for below in listing.folders:
        async for item in _walked(below):
            yield item
            match item:
                case Err():
                    return
                case _:
                    pass


files_under: Final = stream(_walked)


@record
class _Ticket:
    lock: Path
    mine: Path


def _is_ticket(file: Path, /) -> bool:
    return file.name.isdecimal()


def _place_in_queue(ticket: Path, /) -> int:
    return int(ticket.name)


def _own_folder(kind: FileKind, *, folder: Path) -> Result[None, OSError]:
    if kind is FileKind.DIRECTORY:
        return Ok(None)
    reason = strerror(ENOTDIR)
    refused = NotADirectoryError(ENOTDIR, reason, folder)
    return Err(refused)


@do
def _ticket_taken(lock: Path, /) -> Steps[_Ticket, OSError]:
    queue = lock.with_name(f"{lock.name}.queue")
    yield from (queue >> ensured_directory)
    kind = queue >> link_stat >> _kind
    yield from (kind >> partial(_own_folder, folder=queue))
    tickets = yield from (files_under(queue) >> kept(_is_ticket) ^ FrozenList)
    last = max(map(_place_in_queue, tickets), default=0)
    mine = queue / str(last + 1)
    yield from (b"" >> New(mine))
    return _Ticket(lock=lock, mine=mine)


_cleared: Final = unlinked.on(FileNotFoundError) | Ok(None)


def _ticket_returned(ticket: _Ticket, _: Ending) -> Effect[object]:
    return (ticket.mine >> unlinked) | Ok(None)


_take_ticket: Final = retry(on=FileExistsError)[Spaced(seconds=0)](
    _ticket_taken
)


@do
def _in_line(lock: Path, /) -> Steps[_Ticket, OSError, Scope]:
    taking = lock >> _take_ticket
    ticket = yield from taking.released(by=_ticket_returned)
    yield from (ticket.mine >> waiting(exclusive()))
    return ticket


in_line: Final = Pipeline(_in_line)


@do
def _at_front(
    ticket: _Ticket,
    /,
) -> Steps[Path, Held | OSError, Scope]:
    place = _place_in_queue(ticket.mine)

    def is_ahead(other: Path) -> bool:
        return _is_ticket(other) and _place_in_queue(other) < place

    ahead = files_under(ticket.mine.parent) >> kept(is_ahead)
    tickets = yield from (ahead ^ ordered(by=_place_in_queue) ^ FrozenList)
    for other in reversed(tickets):
        yield from (other >> exclusive())
        yield from (other >> _cleared)
    return ticket.lock


at_front: Final = Pipeline(_at_front)


@overload
def optional[B, E, R](step: Effect[B, E, R], /) -> Effect[B | None, E, R]: ...


@overload
def optional[A, B, E, R](
    step: Pipeline[A, B, E, R],
    /,
) -> Pipeline[A, B | None, E, R]: ...


def optional[A, B, E, R](
    step: Pipeline[A, B, E, R] | Effect[B, E, R],
    /,
) -> Pipeline[A, B | None, E, R] | Effect[B | None, E, R]:
    return step.on(FileNotFoundError) | Ok(None)


def _body[T, B, F, S](
    body: Callable[[T], Effect[B, F, S] | Result[B, F] | B]
    | Pipeline[T, B, F, S]
    | Effect[B, F, S],
    /,
) -> Callable[[T], Effect[B, F, S] | Result[B, F] | B] | Pipeline[T, B, F, S]:
    match body:
        case Effect():

            def afterwards(_: T) -> Effect[B, F, S]:
                return body

            return afterwards
        case _:
            require_step(body, Pipeline)
            return body


@NeedsBody.register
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
        self,
        body: Callable[[T], Result[B, F] | B],
        /,
    ) -> Pipeline[A, B, E | F, R]: ...

    @overload
    def __call__[B, F = Never](
        self,
        body: Effect[B, F, Scope],
        /,
    ) -> Pipeline[A, B, E | F, R]: ...

    @overload
    def __call__[B, F = Never, S = Never](
        self,
        body: Effect[B, F, Scope | S],
        /,
    ) -> Pipeline[A, B, E | F, R | S]: ...

    def __call__[B, F = Never, S = Never](
        self,
        body: Callable[[T], Effect[B, F, Scope | S] | Result[B, F] | B]
        | Pipeline[T, B, F, Scope | S]
        | Effect[B, F, Scope | S],
        /,
    ) -> Pipeline[A, B, E | F, R | S]:
        checked = self.writer >> _body(body)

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
        case Resource():
            return cast("Pipeline[A, T, E, R]", writer.receiver())
        case _:
            raise _ExpectedWriterError


@final
class _Published:
    @overload
    def __getitem__[E](
        self,
        writer: Resource[E, object],
        /,
    ) -> _Publication[bytes | str, bytes | str, E | Malformed, Never]: ...

    @overload
    def __getitem__[A, T, E](
        self,
        writer: Pipeline[A, T, E, Scope],
        /,
    ) -> _Publication[A, T, E, Never]: ...

    @overload
    def __getitem__[A, T, E, R](
        self,
        writer: Pipeline[A, T, E, Scope | R],
        /,
    ) -> _Publication[A, T, E, R]: ...

    def __getitem__[A, T, E, R](
        self,
        writer: object,
        /,
    ) -> _Publication[A, T, E, R]:
        return _Publication(writer=_writer(writer))


published: Final = _Published()
