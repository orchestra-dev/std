import socket
from asyncio import Semaphore, get_running_loop
from errno import EMSGSIZE
from functools import partial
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
    recv_fds,
    send_fds,
)
from typing import Final, Never, cast, final, overload
lazy from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

from anyio import wait_readable, wait_writable

from std import _subscription
from std._scope import task_group
from std._steps import require_step
from std.codec import Utf8
from std.effect import Effect, Ending, Scope, catching, effect
from std.files import STDERR, unlinked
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


@final
@stateful
class _Line:
    socket: socket.socket
    whole: bool
    held: bytearray

    async def received(self) -> bytes:
        loop = get_running_loop()
        found = await loop.sock_recv(self.socket, _PIECE + 1)
        if self.whole and len(found) > _PIECE:
            raise OSError(EMSGSIZE, strerror(EMSGSIZE))
        return found

    async def sent(self, data: bytes) -> None:
        if self.whole and len(data) > _PIECE:
            raise OSError(EMSGSIZE, strerror(EMSGSIZE))
        await get_running_loop().sock_sendall(self.socket, data)

    async def piece(self) -> bytes:
        if self.held:
            found = bytes(self.held)
            self.held.clear()
            return found
        return await self.received()

    async def row(self) -> bytes | None:
        while (end := self.held.find(b"\n")) < 0:
            more = await self.received()
            if not more:
                return await self.piece() if self.held else None
            self.held.extend(more)
        found = bytes(self.held[:end])
        del self.held[: end + 1]
        return found

    async def rest(self) -> bytes:
        found = bytearray()
        while piece := await self.piece():
            found.extend(piece)
        return bytes(found)


def _line(opened: socket.socket, *, whole: bool) -> _Line:
    opened.setblocking(False)
    return _Line(socket=opened, whole=whole, held=bytearray())


@catching(OSError)
async def _sent(data: bytes, *, line: _Line) -> None:
    await line.sent(data)


@catching(OSError)
async def _rest(line: _Line) -> bytes:
    return await line.rest()


@catching(OSError)
async def _finished(line: _Line) -> None:
    line.socket.shutdown(SHUT_WR)


@catching(OSError)
async def _handed(data: bytes, *, line: _Line, descriptor: int) -> None:
    if line.whole and len(data) > _PIECE:
        raise OSError(EMSGSIZE, strerror(EMSGSIZE))
    await wait_writable(line.socket)
    sent = send_fds(line.socket, [data], [descriptor])
    if not line.whole:
        await line.sent(data[sent:])


@catching(OSError)
async def _parcel(line: _Line) -> Parcel:
    await wait_readable(line.socket)
    found: tuple[bytes, list[int], int, object] = recv_fds(
        line.socket, _PIECE, 1, MSG_CMSG_CLOEXEC
    )
    data, descriptors, *_ = found
    match descriptors:
        case [int() as descriptor]:
            return Parcel(data=data, descriptor=descriptor)
        case _:
            for descriptor in descriptors:
                close(descriptor)
            message = "The message carried no single descriptor"
            raise ConnectionError(message)


@effect
async def _dropped(parcel: Parcel, _: Ending) -> Result[None, Never]:
    return Ok(close(parcel.descriptor))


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
        return _finished(self._line)

    @property
    def parcel(self) -> Effect[Parcel, OSError, Scope]:
        return _parcel(self._line).released(by=_dropped)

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
    name: str | tuple[str, int]


async def _places(address: Address, *, listening: bool) -> Sequence[_Place]:
    match address:
        case Unix(path=path) | Packets(path=path):
            return (_Place(family=AddressFamily.AF_UNIX, name=str(path)),)
        case Tcp(host=host, port=port):
            found = await get_running_loop().getaddrinfo(
                host,
                port,
                type=SOCK_STREAM,
                flags=AI_PASSIVE if listening else 0,
            )
            return tuple(
                _Place(family=family, name=(str(name[0]), int(name[1])))
                for family, _, _, _, name in found
            )


def _whole(address: Address) -> bool:
    return isinstance(address, Packets)


def _new(address: Address, *, place: _Place) -> socket.socket:
    kind = SOCK_SEQPACKET if _whole(address) else SOCK_STREAM
    opened = socket.socket(place.family, kind)
    opened.setblocking(False)
    return opened


async def _opened(address: Address) -> _Line:
    failure = OSError("The address has no place to connect to")
    for place in await _places(address, listening=False):
        opened = _new(address, place=place)
        try:
            await get_running_loop().sock_connect(opened, place.name)
            return _ready(opened, address=address)
        except OSError as error:
            opened.close()
            failure = error
        except BaseException:
            opened.close()
            raise
    raise failure


def _ready(opened: socket.socket, *, address: Address) -> _Line:
    if isinstance(address, Tcp):
        opened.setsockopt(IPPROTO_TCP, TCP_NODELAY, 1)
    return _line(opened, whole=_whole(address))


@catching(OSError)
async def _joined(address: Address) -> _Line:
    return await _opened(address)


@effect
async def _hung_up(line: _Line, _: Ending) -> Result[None, Never]:
    return Ok(line.socket.close())


def _connected(address: Address) -> Effect[Connection, OSError, Scope]:
    return _joined(address).released(by=_hung_up) >> Connection


@catching(OSError)
async def _bound(address: Address) -> Listener:
    place, *_ = await _places(address, listening=True)
    opened = _new(address, place=place)
    try:
        match address:
            case Tcp():
                opened.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
                opened.bind(place.name)
                name = cast("tuple[object, int]", opened.getsockname())
                _, port, *_ = name
                at = Tcp(host=address.host, port=port)
            case at:
                opened.bind(place.name)
        opened.listen()
    except BaseException:
        opened.close()
        raise
    return Listener(socket=opened, address=at)


@effect
async def _stopped(listener: Listener, _: Ending) -> Result[None, Never]:
    listener.socket.close()
    match listener.address:
        case Tcp():
            return Ok(None)
        case Unix(path=path) | Packets(path=path):
            return await ((path >> unlinked).on(OSError) | Ok(None))


def _listening(address: Address) -> Effect[Listener, OSError, Scope]:
    return _bound(address).released(by=_stopped)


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
                _ = await by(_ready(opened, address=listener.address))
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
    line = await _opened(address)
    with line.socket:
        await line.sent(request)
        line.socket.shutdown(SHUT_WR)
        return await line.rest()


def Peer(address: Address, /) -> Pipeline[bytes | str, bytes, _Lost]:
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
    async def talk(line: _Line) -> Result[None, Malformed]:
        found = value(await (Ok(await line.rest()) >> reply))
        match to_bytes(found):
            case Ok(data):
                return Ok(await line.sent(data))
            case Err(error):
                return Err(error)

    return _serving(talk, at_once=at_once)
