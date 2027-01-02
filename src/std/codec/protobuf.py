from io import BytesIO
from typing import Final, Protocol, final, override
lazy from collections.abc import Iterator, Mapping

lazy from google.protobuf.descriptor import FieldDescriptor
lazy from google.protobuf.message import DecodeError, Message

from std.collections import FrozenList
from std.record import error, record
from std.result import Err, Ok, Result
from std.schema import Malformed

_MAX_DEPTH: Final = 100
_CONTINUATION: Final = 0x80
_LENGTH_DELIMITED: Final = 2
_END_GROUP: Final = 4


@final
@record
class Field:
    number: int
    wire: int
    start: int
    payload: int
    end: int


@final
@error
class _WireError(ValueError):
    at: int
    reason: str

    @override
    def __str__(self) -> str:
        return f"at byte {self.at}, {self.reason}"


def _varint(source: BytesIO, stop: int, *, bits: int = 64) -> int:
    at = source.tell()
    if at >= stop:
        raise _WireError(at=at, reason="truncated varint")
    [byte] = source.read(1)
    if byte >= 1 << bits:
        raise _WireError(at=at, reason="varint overflow")
    if byte < _CONTINUATION:
        return byte
    return (byte & 0x7F) | (_varint(source, stop, bits=bits - 7) << 7)


def _skip(source: BytesIO, stop: int, *, size: int, name: str) -> int:
    payload = source.tell()
    if payload + size > stop:
        raise _WireError(at=stop, reason=f"truncated {name}")
    _ = source.seek(payload + size)
    return payload


def _group(source: BytesIO, stop: int, *, number: int, depth: int) -> None:
    while source.tell() < stop:
        item = _field(source, stop, depth=depth)
        if item.wire == _END_GROUP:
            if item.number != number:
                raise _WireError(at=item.start, reason="mismatched end group")
            return
    raise _WireError(at=stop, reason="unterminated group")


def _payload(
    source: BytesIO,
    stop: int,
    *,
    tag: int,
    at: int,
    depth: int,
) -> int:
    start = source.tell()
    match tag & 7:
        case 0:
            _ = _varint(source, stop)
        case 1:
            return _skip(source, stop, size=8, name="fixed64")
        case 2:
            size = _varint(source, stop, bits=31)
            return _skip(source, stop, size=size, name="length-delimited field")
        case 3:
            if depth >= _MAX_DEPTH:
                raise _WireError(at=at, reason="nesting limit exceeded")
            _group(source, stop, number=tag >> 3, depth=depth + 1)
        case 4:
            return start
        case 5:
            return _skip(source, stop, size=4, name="fixed32")
        case _:
            raise _WireError(at=at, reason="invalid wire type")
    return start


def _field(source: BytesIO, stop: int, *, depth: int) -> Field:
    start = source.tell()
    tag = _varint(source, stop, bits=32)
    if not tag >> 3:
        raise _WireError(at=start, reason="invalid field number")
    payload = _payload(source, stop, tag=tag, at=start, depth=depth)
    return Field(
        number=tag >> 3,
        wire=tag & 7,
        start=start,
        payload=payload,
        end=source.tell(),
    )


def _fields(source: BytesIO, stop: int, *, depth: int = 0) -> Iterator[Field]:
    while source.tell() < stop:
        item = _field(source, stop, depth=depth)
        if item.wire == _END_GROUP:
            raise _WireError(at=item.start, reason="unexpected end group")
        yield item


def fields(data: bytes, /) -> Result[FrozenList[Field], Malformed]:
    try:
        found = _fields(BytesIO(data), len(data))
        return Ok(FrozenList.of(found))
    except _WireError as failure:
        return Err(Malformed(message=f"Invalid protobuf {failure}"))


class _Descriptor(Protocol):
    @property
    def fields_by_number(self) -> Mapping[int, _Definition]: ...


class _Definition(Protocol):
    @property
    def message_type(self) -> _Descriptor | None: ...

    @property
    def type(self) -> int: ...

    @property
    def full_name(self) -> str: ...

    @property
    def is_repeated(self) -> bool: ...


def _packed(source: BytesIO, field: Field, *, known: _Definition) -> None:
    match known.type:
        case (
            FieldDescriptor.TYPE_FIXED64
            | FieldDescriptor.TYPE_SFIXED64
            | FieldDescriptor.TYPE_DOUBLE
        ):
            width = 8
        case (
            FieldDescriptor.TYPE_FIXED32
            | FieldDescriptor.TYPE_SFIXED32
            | FieldDescriptor.TYPE_FLOAT
        ):
            width = 4
        case _:
            _ = source.seek(field.payload)
            while source.tell() < field.end:
                _ = _varint(source, field.end)
            return
    if (field.end - field.payload) % width:
        raise _WireError(
            at=field.end,
            reason=f"misaligned packed values in {known.full_name}",
        )


def _string(source: BytesIO, field: Field, *, name: str) -> None:
    _ = source.seek(field.payload)
    try:
        _ = source.read(field.end - field.payload).decode()
    except UnicodeDecodeError as failure:
        raise _WireError(
            at=field.payload + failure.start, reason=f"invalid UTF-8 in {name}"
        ) from failure


def _delimited(
    source: BytesIO,
    field: Field,
    *,
    known: _Definition,
    depth: int,
) -> None:
    if known.message_type is not None:
        if depth >= _MAX_DEPTH:
            raise _WireError(at=field.start, reason="nesting limit exceeded")
        _ = source.seek(field.payload)
        _diagnose(source, field.end, schema=known.message_type, depth=depth + 1)
    elif known.type == FieldDescriptor.TYPE_STRING:
        _string(source, field, name=known.full_name)
    elif known.is_repeated and known.type != FieldDescriptor.TYPE_BYTES:
        _packed(source, field, known=known)


def _diagnose(
    source: BytesIO,
    stop: int,
    *,
    schema: _Descriptor,
    depth: int = 0,
) -> None:
    for field in _fields(source, stop, depth=depth):
        known = schema.fields_by_number.get(field.number)
        if known is not None and field.wire == _LENGTH_DELIMITED:
            _delimited(source, field, known=known, depth=depth)


@final
class Protobuf[T: Message]:
    def __init__(self, schema: type[T], /) -> None:
        self.schema: Final = schema

    def _failure(
        self,
        data: bytes,
        cause: DecodeError | UnicodeDecodeError,
    ) -> Malformed:
        descriptor = self.schema.DESCRIPTOR
        try:
            _diagnose(BytesIO(data), len(data), schema=descriptor)
        except _WireError as failure:
            return Malformed(message=f"Invalid {descriptor.name} {failure}")
        return Malformed(
            message=f"Invalid {descriptor.name} in bytes [0, {len(data)}), {cause}"
        )

    def parse(self, data: bytes, /) -> Result[T, Malformed]:
        try:
            return Ok(self.schema.FromString(data))
        except (DecodeError, UnicodeDecodeError) as failure:
            return Err(self._failure(data, failure))
