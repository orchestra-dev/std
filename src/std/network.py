import socket
from asyncio import Semaphore, get_running_loop
from contextlib import asynccontextmanager, contextmanager, suppress
from errno import EMSGSIZE
from functools import partial
from io import BytesIO
from os import close, strerror
from pathlib import Path
from socket import (
    AI_PASSIVE,
    IPPROTO_TCP,
    MSG_CMSG_CLOEXEC,
    SHUT_WR,
    SO_REUSEADDR,
    SOCK_SEQPACKET,
    SOCK_STREAM,
    SOL_SOCKET,
    TCP_NODELAY,
    AddressFamily,
    SocketKind,
    recv_fds,
    send_fds,
)
from typing import Final, Never, TypeIs, assert_never, cast, final, overload
lazy from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Generator,
    Sequence,
)

from anyio import wait_readable, wait_writable

from std import _subscription, result
from std._scope import task_group
from std._steps import require_step
from std.codec import Utf8
from std.effect import Effect, Scope, catching, entered
from std.files import STDERR
from std.record import record, stateful
from std.result import Err, Ok, Result, value
from std.schema import Malformed, to_bytes
from std.stream import Pipeline, PureStep, Resource, Stream, stream

_PIECE: Final = 1 << 16


@final
@record
class Tcp:
    host: str
    port: int


@final
@record
class Unix:
    path: Path


@final
@record
class Packets:
    path: Path


type Address = Tcp | Unix | Packets


@final
@record
class Parcel:
    data: bytes
    descriptor: int


def _refill(buffer: BytesIO, data: bytes) -> None:
    _ = buffer.seek(0)
    _ = buffer.truncate()
    _ = buffer.write(data)
    _ = buffer.seek(0)


@final
@stateful
class _Line:
    socket: socket.socket
    whole: bool
    held: BytesIO
    begun: BytesIO

    def fitting(self, data: bytes) -> bytes:
        if self.whole and len(data) > _PIECE:
            raise OSError(EMSGSIZE, strerror(EMSGSIZE))
        return data

    async def received(self) -> bytes:
        loop = get_running_loop()
        return self.fitting(await loop.sock_recv(self.socket, _PIECE + 1))

    async def sent(self, data: bytes) -> None:
        loop = get_running_loop()
        await loop.sock_sendall(self.socket, self.fitting(data))

    def row_begun(self) -> bytes:
        found = self.begun.getvalue()
        _refill(self.begun, b"")
        return found

    async def piece(self) -> bytes:
        found = self.row_begun() + self.held.read()
        return found or await self.received()

    async def row(self) -> bytes | None:
        while not (part := self.held.readline()).endswith(b"\n"):
            _ = self.begun.write(part)
            more = await self.received()
            if not more:
                return self.row_begun() or None
            _refill(self.held, more)
        return self.row_begun() + part.removesuffix(b"\n")

    async def rest(self) -> bytes:
        found = BytesIO()
        while piece := await self.piece():
            _ = found.write(piece)
        return found.getvalue()


def _line(opened: socket.socket, *, address: Address) -> _Line:
    match address:
        case Tcp():
            opened.setsockopt(IPPROTO_TCP, TCP_NODELAY, 1)
        case _:
            pass
    opened.settimeout(0)
    return _Line(
        socket=opened,
        whole=_keeps_messages(address),
        held=BytesIO(),
        begun=BytesIO(),
    )


def _keeps_messages(address: Address) -> TypeIs[Packets]:
    return isinstance(address, Packets)


@catching(OSError)
async def _sent(data: bytes, *, line: _Line) -> None:
    await line.sent(data)


@catching(OSError)
async def _rest(line: _Line) -> bytes:
    return await line.rest()


@result.catching(OSError)
def _finished(line: _Line) -> None:
    line.socket.shutdown(SHUT_WR)


@catching(OSError)
async def _handed(data: bytes, *, line: _Line, descriptor: int) -> None:
    message = line.fitting(data)
    await wait_writable(line.socket)
    sent = send_fds(line.socket, [message], [descriptor])
    if not line.whole:
        await line.sent(message[sent:])


@catching(OSError)
async def _readable(line: _Line) -> _Line:
    await wait_readable(line.socket)
    return line


@contextmanager
def _parcel(line: _Line) -> Generator[Parcel]:
    data, descriptors, *_ = recv_fds(line.socket, _PIECE, 1, MSG_CMSG_CLOEXEC)
    try:
        match descriptors:
            case [int() as descriptor]:
                yield Parcel(data=data, descriptor=descriptor)
            case _:
                message = "The message carried no descriptor"
                raise ConnectionError(message)
    finally:
        for descriptor in descriptors:
            close(descriptor)


def _opened_parcel(line: _Line) -> Effect[Parcel, OSError, Scope]:
    return entered(partial(_parcel, line), catching=OSError)


@stream
async def _pieces(line: _Line) -> AsyncGenerator[Result[bytes, OSError]]:
    try:
        while piece := await line.piece():
            yield Ok(piece)
    except OSError as error:
        yield Err(error)


@stream
async def _rows(
    line: _Line,
) -> AsyncGenerator[Result[str, OSError | Malformed]]:
    try:
        while (row := await line.row()) is not None:
            yield Utf8.parse(row.removesuffix(b"\r"))
    except OSError as error:
        yield Err(error)


@final
class Connection:
    __slots__: Sequence[str] = ("_line",)

    def __init__(self, line: _Line, /) -> None:
        self._line: Final = line

    @property
    def wire(self) -> Resource[OSError]:
        return Resource(
            receiver=partial(_sent, line=self._line), source=_rest(self._line)
        )

    @property
    def pieces(self) -> Stream[bytes, OSError]:
        return _pieces(self._line)

    @property
    def lines(self) -> Stream[str, OSError | Malformed]:
        return _rows(self._line)

    @property
    def finished(self) -> Effect[None, OSError]:
        return Ok(self._line) >> _finished

    @property
    def parcel(self) -> Effect[Parcel, OSError, Scope]:
        return _readable(self._line) >> _opened_parcel

    def handing(self, descriptor: int, /) -> Resource[OSError, object]:
        return Resource(
            receiver=partial(_handed, line=self._line, descriptor=descriptor)
        )


@final
@stateful
class Listener:
    socket: socket.socket
    address: Address


@final
@record
class _Place:
    family: AddressFamily
    name: str | tuple[object, ...]


async def _found_places(
    address: Address,
    *,
    flags: int = 0,
) -> Sequence[_Place]:
    match address:
        case Unix(path=path) | Packets(path=path):
            return (_Place(family=AddressFamily.AF_UNIX, name=str(path)),)
        case Tcp(host=host, port=port):
            found = await get_running_loop().getaddrinfo(
                host, port, type=SOCK_STREAM, flags=flags
            )
            return tuple(
                _Place(family=family, name=name)
                for family, _, _, _, name in found
            )
        case _:
            assert_never(address)


_places: Final = catching(OSError)(_found_places)


def _kind(address: Address) -> SocketKind:
    return SOCK_SEQPACKET if _keeps_messages(address) else SOCK_STREAM


async def _joined(line: _Line, *, place: _Place) -> OSError | None:
    try:
        await get_running_loop().sock_connect(line.socket, place.name)
    except OSError as error:
        return error
    return None


@asynccontextmanager
async def _opened(
    address: Address,
    *,
    places: Sequence[_Place],
) -> AsyncGenerator[_Line]:
    failures = list[OSError]()
    for place in places:
        with socket.socket(place.family, _kind(address)) as opened:
            line = _line(opened, address=address)
            failure = await _joined(line, place=place)
            if failure is None:
                yield line
                return
            failures.append(failure)
    *_, last = failures
    raise last


def _connected(address: Address) -> Effect[Connection, OSError, Scope]:
    def opened(places: Sequence[_Place]) -> Effect[_Line, OSError, Scope]:
        return entered(
            partial(_opened, address, places=places), catching=OSError
        )

    return _places(address) >> opened >> Connection


def _port(opened: socket.socket) -> int:
    name = cast("tuple[object, int]", opened.getsockname())
    _, port, *_ = name
    return port


@contextmanager
def _bound(
    address: Address,
    *,
    places: Sequence[_Place],
) -> Generator[Listener]:
    place, *_ = places
    with socket.socket(place.family, _kind(address)) as opened:
        opened.settimeout(0)
        match address:
            case Tcp(host=host):
                opened.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
                opened.bind(place.name)
                opened.listen()
                at = Tcp(host=host, port=_port(opened))
                yield Listener(socket=opened, address=at)
            case Unix(path=path) | Packets(path=path):
                opened.bind(place.name)
                with _removed_after(path):
                    opened.listen()
                    yield Listener(socket=opened, address=address)
            case _:
                assert_never(address)


@contextmanager
def _removed_after(path: Path) -> Generator[None]:
    try:
        yield
    finally:
        with suppress(OSError):
            path.unlink()


def _listening(address: Address) -> Effect[Listener, OSError, Scope]:
    def bound(places: Sequence[_Place]) -> Effect[Listener, OSError, Scope]:
        return entered(
            partial(_bound, address, places=places), catching=OSError
        )

    return _places(address, flags=AI_PASSIVE) >> bound


connected: Final = Pipeline(_connected)
listening: Final = Pipeline(_listening)


async def _attended(
    listener: Listener,
    *,
    by: Callable[[_Line], Awaitable[object]],
    at_once: int,
) -> None:
    places = Semaphore(at_once)

    async def attend(opened: socket.socket) -> None:
        try:
            with opened:
                _ = await by(_line(opened, address=listener.address))
        finally:
            places.release()

    async with task_group() as group:
        while True:
            _ = await places.acquire()
            loop = get_running_loop()
            caller: tuple[socket.socket, object] = await loop.sock_accept(
                listener.socket
            )
            opened, _ = caller
            _ = group.start_soon(attend, opened)


type _Lost = OSError | Malformed


async def _reported(talk: Awaitable[Result[object, _Lost]]) -> None:
    match await talk:
        case Err(error):
            lost = f"std.network: a connection failed: {error}\n"
            _ = await (lost >> STDERR)
        case _:
            pass


def _serving[S](
    talk: Callable[[_Line], Effect[object, _Lost, S]],
    /,
    *,
    at_once: int,
) -> Pipeline[Listener, None, OSError, S]:
    async def attend(line: _Line) -> None:
        await _reported(talk(line))

    accept = catching(OSError)(partial(_attended, by=attend, at_once=at_once))
    return cast("Pipeline[Listener, None, OSError, S]", Pipeline(accept))


type _Step[A, B, F, S] = Callable[[A], Effect[B, F, S]] | Pipeline[A, B, F, S]


@overload
def accepting(
    step: _Step[Connection, object, _Lost, Scope],
    /,
    *,
    at_once: int = 100,
) -> Pipeline[Listener, None, OSError]: ...


@overload
def accepting[S](
    step: _Step[Connection, object, _Lost, Scope | S],
    /,
    *,
    at_once: int = 100,
) -> Pipeline[Listener, None, OSError, S]: ...


def accepting[S](
    step: _Step[Connection, object, _Lost, Scope | S],
    /,
    *,
    at_once: int = 100,
) -> Pipeline[Listener, None, OSError, S]:
    require_step(step, Pipeline)

    def talk(line: _Line) -> Effect[object, _Lost, S]:
        return _subscription.effect_scope(Ok(Connection(line)) >> step)

    return _serving(talk, at_once=at_once)


@catching(OSError)
async def _exchanged(request: bytes, *, address: Address) -> bytes:
    places = await _found_places(address)
    async with _opened(address, places=places) as line:
        await line.sent(request)
        line.socket.shutdown(SHUT_WR)
        return await line.rest()


def peer(address: Address, /) -> Pipeline[bytes | str, bytes, _Lost]:
    return Pipeline(to_bytes) >> partial(_exchanged, address=address)


def serving[S = Never](
    step: Callable[[bytes], Effect[bytes | str, Never, S]]
    | Pipeline[bytes, bytes | str, Never, S]
    | PureStep[bytes, [], bytes | str]
    | Callable[[bytes], bytes | str],
    /,
    *,
    at_once: int = 100,
) -> Pipeline[Listener, None, OSError, S]:
    require_step(step, Pipeline)
    reply = cast("Pipeline[bytes, bytes | str, Never, S]", step)

    @catching(OSError)
    async def talk(line: _Line) -> Result[None, _Lost]:
        found = value(await (Ok(await line.rest()) >> reply))
        return await (to_bytes(found) >> partial(_sent, line=line))

    return _serving(talk, at_once=at_once)
