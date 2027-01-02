import sys
from datetime import UTC, datetime, timedelta
from errno import EINVAL
from functools import partial
from json import dumps
from math import isfinite
from os import getpid
from pathlib import Path
from typing import Final, Literal, Never, final
lazy from collections.abc import Mapping, Sequence
lazy from typing import TextIO

from std._scope import no_attributes
from std.codec import Json, JsonValue
from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import grouped
from std.effect import (
    Attribute,
    Cancelled,
    Clock,
    Effect,
    Environment,
    Scope,
    Span,
    SpanEnding,
    Steps,
    Succeeded,
    Tracer,
    TracerPort,
    Unset,
    do,
    effect,
    entered,
    variable,
)
from std.files import Log, ensured_directory
from std.record import record, stateful
from std.result import Err, Ok, Result, collected
from std.schema import Malformed
lazy from std.stream import Stream

TELEMETRY: Final = Path("~/.local/share/telemetry")

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)
_DELTA: Final = 1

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
    return FrozenList.of(
        {"key": key, "value": _value(value)}
        for key, value in attributes.items()
    )


def _resource(service: str) -> JsonValue:
    return {"attributes": _attributes({"service.name": service})}


def _home(home: str) -> Result[Path, Unset]:
    path = Path(home)
    return Ok(path) if path.is_absolute() else Err(Unset(name="HOME"))


@do
def _root(root: Path) -> Steps[Path, Unset, Environment]:
    if not root.is_relative_to("~"):
        return root
    home = yield from variable("HOME") >> _home
    return home / root.relative_to("~")


@do
def _directory(
    service: str,
    /,
    *,
    root: Path,
) -> Steps[Path, OSError | Unset, Environment]:
    if (
        not service
        or service == ".."
        or Path(service).name != service
        or "\0" in service
    ):
        yield from Err(
            OSError(EINVAL, "Expected one telemetry service name", service)
        )
    base = yield from _root(root)
    path = base / service
    yield from path >> ensured_directory
    return path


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
    request = {
        "resourceSpans": [
            {
                "resource": _resource(service),
                "scopeSpans": [{"spans": [_span(span)]}],
            }
        ]
    }
    return dumps(request, separators=(",", ":")) + "\n"


@effect
def _wrote(text: str, *, file: TextIO | None) -> Result[None, Never]:
    _ = (file if file is not None else sys.stderr).write(text)
    return Ok(None)


def _line_written(
    span: Span,
    *,
    file: TextIO,
    service: str,
) -> Effect[None, Never]:
    return _wrote(_line(span, service=service), file=file)


def _exporter(file: TextIO, *, service: str) -> TracerPort:
    return partial(_line_written, file=file, service=service)


@do
def written(
    service: str,
    /,
    *,
    root: Path = TELEMETRY,
) -> Steps[TracerPort, OSError | Unset, Scope | Environment]:
    directory = yield from _directory(service, root=root)
    path = directory / f"traces-{getpid()}.jsonl"
    opened = yield from entered(
        partial(path.open, "a", buffering=1, encoding="utf-8"), catching=OSError
    )
    return _exporter(opened, service=service)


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
    span: Span,
    *,
    ports: Sequence[TracerPort],
) -> Result[None, Never]:
    for port in ports:
        await Tracer.export(port, span)
    return Ok(None)


def exported_to(*ports: TracerPort) -> TracerPort:
    return partial(_fanned, ports=FrozenList.of(ports))


@final
@record
class Metric:
    name: str
    kind: Literal["gauge", "counter"]
    value: int | float
    attributes: FrozenOrderedDict[str, Attribute]


def gauge(
    name: str,
    value: float,
    /,
    *,
    attributes: Mapping[str, Attribute] = no_attributes,
) -> Metric:
    return Metric(
        name=name,
        kind="gauge",
        value=value,
        attributes=FrozenOrderedDict.of(attributes),
    )


def counter(
    name: str,
    /,
    *,
    delta: float,
    attributes: Mapping[str, Attribute] = no_attributes,
) -> Metric:
    return Metric(
        name=name,
        kind="counter",
        value=delta,
        attributes=FrozenOrderedDict.of(attributes),
    )


def _fits_int64(value: Attribute) -> bool:
    return not isinstance(value, int) or -(1 << 63) <= value < (1 << 63)


def _valid(reading: Metric) -> bool:
    value = reading.value
    match value:
        case bool():
            return False
        case float() if not isfinite(value):
            return False
        case _ if reading.kind == "counter" and value < 0:
            return False
        case _:
            pass
    values = reading.attributes.values()
    return _fits_int64(value) and all(map(_fits_int64, values))


def _point(reading: Metric, *, at: str) -> JsonValue:
    value = reading.value
    amount: Mapping[str, JsonValue] = (
        {"asInt": str(value)} if isinstance(value, int) else {"asDouble": value}
    )
    return {
        "timeUnixNano": at,
        "attributes": _attributes(reading.attributes),
        **amount,
    }


def _metric(
    readings: Sequence[Metric],
    *,
    at: str,
) -> Result[JsonValue, Malformed]:
    first = next(iter(readings))
    if any(reading.kind != first.kind for reading in readings):
        return Err(
            Malformed(message=f"Mixed gauge and counter for {first.name}")
        )
    if not all(map(_valid, readings)):
        return Err(Malformed(message=f"Invalid numeric value for {first.name}"))
    points = FrozenList.of(_point(reading, at=at) for reading in readings)
    if first.kind == "gauge":
        return Ok({"name": first.name, "gauge": {"dataPoints": points}})
    return Ok({
        "name": first.name,
        "sum": {
            "dataPoints": points,
            "aggregationTemporality": _DELTA,
            "isMonotonic": True,
        },
    })


def _name(reading: Metric) -> str:
    return reading.name


@do
def _batch(
    readings: Sequence[Metric],
    /,
    *,
    service: str,
    root: Path,
) -> Steps[None, Malformed | OSError | Unset, Environment | Clock]:
    if not readings:
        return
    clock = yield from Clock.need()
    at = str(((clock.now() - _EPOCH) // _MICROSECOND) * 1000)
    groups = readings ^ grouped(by=_name)
    metrics = yield from collected(
        _metric(group, at=at) for group in groups.values()
    )
    batch: JsonValue = {
        "resource": _resource(service),
        "scopeMetrics": [{"metrics": metrics}],
    }
    text = yield from Json.render({"resourceMetrics": [batch]})
    directory = yield from _directory(service, root=root)
    path = directory / f"metrics-{getpid()}.jsonl"
    _ = yield from (text + "\n") >> Log(path)


@final
@stateful
class WriteMetrics:
    service: str
    root: Path

    def __rxor__[E, R](
        self,
        source: Stream[Metric, E, R] | Effect[Metric, E, R],
        /,
    ) -> Effect[None, E | Malformed | OSError | Unset, R | Environment | Clock]:
        return (source ^ FrozenList) >> partial(
            _batch, service=self.service, root=self.root
        )


def write_metrics(service: str, /, *, root: Path = TELEMETRY) -> WriteMetrics:
    return WriteMetrics(service=service, root=root)
