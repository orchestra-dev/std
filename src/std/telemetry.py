import sys
from asyncio import sleep
from functools import partial
from json import dumps
from math import isfinite
from os import getpid
from pathlib import Path
from typing import Final, Never
lazy from collections.abc import Mapping, Sequence
lazy from typing import TextIO

from std.collections import FrozenList
from std.effect import (
    Attribute,
    Cancelled,
    Effect,
    Scope,
    Span,
    SpanEnding,
    Succeeded,
    TracerPort,
    effect,
    entered,
    threaded,
)
from std.result import Ok, Result
from std.schema import JsonValue

TELEMETRY: Final = Path("~", ".local", "share", "telemetry")

_UNSET: Final = 0

_OK: Final = 1

_ERROR: Final = 2


def _value(value: Attribute) -> JsonValue:
    match value:
        case str():
            return {"stringValue": value}
        case bool():
            return {"boolValue": value}
        case int():
            return {"intValue": str(value)}
        case _:
            return {"doubleValue": value if isfinite(value) else dumps(value)}


def _attributes(attributes: Mapping[str, Attribute]) -> JsonValue:
    return FrozenList(
        {"key": key, "value": _value(value)}
        for key, value in attributes.items()
    )


def _code(ending: SpanEnding) -> int:
    match ending:
        case Succeeded():
            return _OK
        case Cancelled():
            return _UNSET
        case _:
            return _ERROR


def _parent(span: Span) -> Mapping[str, JsonValue]:
    return (
        {"parentSpanId": span.parent_id} if span.parent_id is not None else {}
    )


def _span(span: Span) -> JsonValue:
    return {
        "traceId": span.trace_id,
        "spanId": span.span_id,
        **_parent(span),
        "name": span.name,
        "startTimeUnixNano": str(span.started_ns),
        "endTimeUnixNano": str(span.ended_ns),
        "attributes": _attributes(span.attributes),
        "status": {"code": _code(span.ending)},
    }


def _line(span: Span, *, service: str) -> str:
    resource = {"attributes": _attributes({"service.name": service})}
    request = {
        "resourceSpans": [
            {"resource": resource, "scopeSpans": [{"spans": [_span(span)]}]}
        ]
    }
    return dumps(request, separators=(",", ":")) + "\n"


@effect
async def _wrote(text: str, *, file: TextIO | None) -> Result[None, Never]:
    _ = (file if file is not None else sys.stderr).write(text)
    return await sleep(0, Ok(None))


def _line_written(
    span: Span, *, file: TextIO, service: str
) -> Effect[None, Never]:
    return _wrote(_line(span, service=service), file=file)


def _exporter(file: TextIO, *, service: str) -> TracerPort:
    return partial(_line_written, file=file, service=service)


def written(
    service: str, /, *, root: Path = TELEMETRY
) -> Effect[TracerPort, OSError, Scope]:
    path = root.expanduser() / service / f"traces-{getpid()}.jsonl"
    made = threaded(
        partial(path.parent.mkdir, parents=True, exist_ok=True),
        catching=OSError,
    )
    opened = entered(
        partial(path.open, "a", buffering=1, encoding="utf-8"), catching=OSError
    )
    return made >> opened >> partial(_exporter, service=service)


def _ended_as(span: Span) -> str:
    match span.ending:
        case Succeeded():
            return ""
        case Cancelled():
            return " cancelled"
        case _:
            return f" failed ({span.attributes.get('error.type')})"


def _printed_line(span: Span) -> str:
    seconds = (span.ended_ns - span.started_ns) / 1e9
    return f"{span.name} {seconds:.3f}s{_ended_as(span)}\n"


def _printed_to(span: Span, *, file: TextIO | None) -> Effect[None, Never]:
    return _wrote(_printed_line(span), file=file)


def printed(file: TextIO | None = None, /) -> TracerPort:
    return partial(_printed_to, file=file)


@effect
async def _fanned(
    span: Span, *, ports: Sequence[TracerPort]
) -> Result[None, Never]:
    for port in ports:
        _ = await port(span)
    return Ok(None)


def exported_to(*ports: TracerPort) -> TracerPort:
    return partial(_fanned, ports=FrozenList(ports))
