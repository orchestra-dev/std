import re
from math import isfinite
from re import split
from typing import Final, Protocol, final
lazy from collections.abc import Callable, Iterator

from yaml import (
    AliasEvent,
    BaseLoader,
    MappingEndEvent,
    MappingStartEvent,
    MarkedYAMLError,
    ScalarEvent,
    SequenceEndEvent,
    SequenceStartEvent,
    StreamEndEvent,
)
from yaml.reader import ReaderError
lazy from yaml import Event, Mark

from std._formats._values import JsonValue, is_unicode
from std.collections import FrozenList, FrozenOrderedDict
from std.record import error
from std.result import Err, Ok, Result
from std.schema import Malformed

type _NextEvent = Callable[[], Event]

_TAG: Final = "tag:yaml.org,2002:"
_BOOL: Final = _TAG + "bool"
_NULL: Final = _TAG + "null"
_INT: Final = _TAG + "int"
_FLOAT: Final = _TAG + "float"
_STR: Final = _TAG + "str"
_SEQ: Final = _TAG + "seq"
_MAP: Final = _TAG + "map"
_DECIMAL: Final = re.compile(r"[+-]?[0-9]+")
_RADIX: Final = re.compile(r"0o[0-7]+|0x[0-9a-fA-F]+")
_NUMBER: Final = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
)
_NONFINITE: Final = re.compile(r"[+-]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN)")
_MAX_DEPTH: Final = 128


class _Mark(Protocol):
    line: int
    column: int


class _Unreadable(Protocol):
    position: int


class _Parser(Protocol):
    def get_event(self) -> Event: ...
    def get_mark(self) -> Mark: ...
    def dispose(self) -> None: ...


@final
@error
class _InvalidError(ValueError):
    problem: Malformed


def _malformed(mark: _Mark | None, reason: str) -> Malformed:
    line, column = (mark.line + 1, mark.column + 1) if mark else (1, 1)
    return Malformed(
        message=f"Invalid YAML at line {line}, column {column}, {reason}"
    )


def _invalid(event: Event, reason: str) -> _InvalidError:
    return _InvalidError(problem=_malformed(event.start_mark, reason))


def _number(text: str, tag: str | None) -> int | float | str:
    if tag in {None, _INT} and _DECIMAL.fullmatch(text):
        return int(text)
    if tag in {None, _INT} and _RADIX.fullmatch(text):
        return int(text, 0)
    if tag in {None, _FLOAT} and _NUMBER.fullmatch(text):
        number = float(text)
        if not isfinite(number):
            raise ValueError
        return number
    if tag is None and not _NONFINITE.fullmatch(text):
        return text
    raise ValueError


def _scalar(event: ScalarEvent) -> JsonValue:
    text, tag = event.value, event.tag
    if not is_unicode(text):
        raise _invalid(event, "invalid Unicode scalar")
    if tag in {_STR, "!"} or (tag is None and event.style):
        return text
    if tag in {None, _NULL} and text in {"", "~", "null", "Null", "NULL"}:
        return None
    if tag in {None, _BOOL} and text in {
        "true",
        "True",
        "TRUE",
        "false",
        "False",
        "FALSE",
    }:
        return text.lower() == "true"
    try:
        return _number(text, tag)
    except ValueError as failure:
        raise _invalid(event, "invalid or unsupported scalar") from failure


def _sequence(read: _NextEvent, depth: int) -> Iterator[JsonValue]:
    while not isinstance(event := read(), SequenceEndEvent):
        yield _value(event, read, depth=depth)


def _mapping(read: _NextEvent, depth: int) -> FrozenOrderedDict[str, JsonValue]:
    entries = dict[str, JsonValue]()
    while not isinstance(event := read(), MappingEndEvent):
        match _value(event, read, depth=depth):
            case str() as key if key in entries:
                raise _invalid(event, "duplicate key")
            case str() as key:
                entries.update(((key, _value(read(), read, depth=depth)),))
            case _:
                raise _invalid(event, "expected a string key")
    return FrozenOrderedDict.of(entries)


def _value(event: Event, read: _NextEvent, *, depth: int) -> JsonValue:
    match event:
        case ScalarEvent():
            return _scalar(event)
        case SequenceStartEvent() | MappingStartEvent() if depth >= _MAX_DEPTH:
            raise _invalid(event, "nesting limit exceeded")
        case SequenceStartEvent(tag=tag) if tag in {None, "!", _SEQ}:
            return FrozenList.of(_sequence(read, depth + 1))
        case MappingStartEvent(tag=tag) if tag in {None, "!", _MAP}:
            return _mapping(read, depth + 1)
        case AliasEvent():
            raise _invalid(event, "aliases are unsupported")
        case _:
            raise _invalid(event, "unsupported tag")


def _document(read: _NextEvent) -> JsonValue:
    _ = read()
    match read():
        case StreamEndEvent():
            return None
        case _:
            value = _value(read(), read, depth=0)
    _ = read()
    match read():
        case StreamEndEvent():
            return value
        case extra:
            raise _invalid(extra, "expected a single document")


def _unreadable(text: str, failure: _Unreadable) -> Malformed:
    prefix = text[: failure.position]
    lines = split(r"\r\n|[\r\n\x85\u2028\u2029]", prefix)
    last = next(reversed(lines))
    column = len(last) + 1
    return Malformed(
        message=f"Invalid YAML at line {len(lines)}, column {column}, invalid character"
    )


def _parsed(loader: _Parser) -> Result[JsonValue, Malformed]:
    try:
        return Ok(_document(loader.get_event))
    except _InvalidError as failure:
        return Err(failure.problem)
    except MarkedYAMLError as failure:
        return Err(
            _malformed(
                failure.problem_mark
                or failure.context_mark
                or loader.get_mark(),
                failure.problem or "invalid syntax",
            )
        )
    except ValueError, OverflowError:
        mark = loader.get_mark()
        return Err(_malformed(mark, "invalid character or number"))
    finally:
        loader.dispose()


def decode(text: str, /) -> Result[JsonValue, Malformed]:
    try:
        return _parsed(BaseLoader(text))
    except ReaderError as failure:
        return Err(_unreadable(text, failure))
