from pathlib import Path
from typing import Final, assert_type

import pytest
from google.protobuf.descriptor_pb2 import SourceCodeInfo
from google.protobuf.wrappers_pb2 import StringValue
from hypothesis import given, strategies

from std.codec import Protobuf, decode
from std.codec.protobuf import Field, fields
from std.collections import FrozenList
from std.files import read
from std.result import Err, Ok, Result, raised
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline
lazy from std.collections import OrderedSequence

_INFO: Final = Protobuf(SourceCodeInfo)
_UNKNOWN: Final = (
    b"\x18\x81\x00\x21abcdefgh\x2a\x01\x80\x33\x08\x01\x34\x3dijkl"
)


def _paths(info: SourceCodeInfo) -> OrderedSequence[FrozenList[int]]:
    return FrozenList.of(FrozenList.of(item.path) for item in info.location)


def test_generated_messages_keep_mixed_packed_and_signed_values_in_order(
    tmp_path: Path,
) -> None:
    negative = b"\xff" * 9 + b"\x01"
    data = (
        _UNKNOWN
        + b"\x0a\x11\x08\x04\x0a\x0b\x02"
        + negative
        + b"\x08\x09"
        + b"\x0a\x00"
    )
    found = _INFO.parse(data)
    _ = assert_type(found, Result[SourceCodeInfo, Malformed])
    assert isinstance(found, Ok)
    assert _UNKNOWN in found.value.SerializeToString()
    paths = read(bytes) >> decode(_INFO) >> _paths
    _ = assert_type(
        paths,
        Pipeline[Path, OrderedSequence[FrozenList[int]], OSError | Malformed],
    )
    path = tmp_path / "source.pb"
    assert (path >> paths > run).failing_as(type) == Err(FileNotFoundError)
    _ = path.write_bytes(data)
    assert (path >> paths > run) == Ok(
        FrozenList(FrozenList(4, 2, -1, 9), FrozenList[int]())
    )


def test_empty_input_decodes_the_default_message() -> None:
    assert _INFO.parse(b"") == Ok(SourceCodeInfo())
    assert fields(b"") == Ok(FrozenList[Field]())


def test_field_offsets_preserve_original_tags_lengths_and_unknowns() -> None:
    encoded = b"\x8a\x00\x82\x00\x08\x07"
    data = encoded + _UNKNOWN + b"\x0a\x00"
    first, *others = raised(fields(data))
    assert first == Field(number=1, wire=2, start=0, payload=4, end=6)
    assert data[first.payload : first.end] == b"\x08\x07"
    assert data[first.start : first.end] == encoded
    assert (
        b"".join(data[item.start : item.end] for item in others)
        == _UNKNOWN + b"\x0a\x00"
    )
    assert tuple(item.wire for item in others) == (0, 1, 2, 3, 5, 2)


@pytest.mark.parametrize(
    ("data", "at", "reason"),
    [
        (b"\x80", 1, "truncated varint"),
        (b"\x08\x80", 2, "truncated varint"),
        (b"\x08" + b"\x80" * 10, 10, "varint overflow"),
        (b"\x80" * 5, 4, "varint overflow"),
        (b"\x0a" + b"\x80" * 5, 5, "varint overflow"),
        (b"\x0a\x04abc", 5, "truncated length-delimited field"),
        (b"\x11abc", 4, "truncated fixed64"),
        (b"\x15abc", 4, "truncated fixed32"),
        (b"\x00", 0, "invalid field number"),
        (b"\x0f", 0, "invalid wire type"),
        (b"\xff\x01", 0, "invalid wire type"),
        (b"\x0c", 0, "unexpected end group"),
        (b"\x0b\x14", 1, "mismatched end group"),
        (b"\x0b", 1, "unterminated group"),
        (b"\x0b" * 101 + b"\x0c" * 101, 100, "nesting limit exceeded"),
    ],
)
def test_wire_failures_locate_the_first_invalid_or_missing_byte(
    data: bytes,
    at: int,
    reason: str,
) -> None:
    location = f"at byte {at}, {reason}"
    assert fields(data) == Err(
        Malformed(message=f"Invalid protobuf {location}")
    )
    failure = Err(Malformed(message=f"Invalid SourceCodeInfo {location}"))
    assert _INFO.parse(data) == failure
    assert (data >> decode(_INFO) >> _paths > run) == failure


@pytest.mark.parametrize(
    ("data", "at"),
    [
        (b"\x0a\x02\x08\x80\x10\x01", 4),
        (b"\x0a\x03\x0a\x01\x80\x0a\x00", 5),
        (b"\x0a\x04\x0a\x02\x01\x80", 6),
    ],
)
def test_nested_and_packed_varints_stop_at_their_own_boundary(
    data: bytes,
    at: int,
) -> None:
    assert isinstance(fields(data), Ok)
    assert _INFO.parse(data) == Err(
        Malformed(
            message=f"Invalid SourceCodeInfo at byte {at}, truncated varint"
        )
    )


def test_invalid_text_reports_the_absolute_offset() -> None:
    raw = b"\x10\x01\x0a\x02a\xff"
    assert Protobuf(StringValue).parse(raw) == Err(
        Malformed(
            message="Invalid StringValue at byte 5, invalid UTF-8 in google.protobuf.StringValue.value"
        )
    )


@given(strategies.binary())
def test_scanned_fields_reconstruct_the_input(data: bytes) -> None:
    match fields(data):
        case Ok(parts):
            assert (
                b"".join(data[item.start : item.end] for item in parts) == data
            )
        case failure:
            assert "at byte" in failure.error.message
