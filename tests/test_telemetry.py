from collections.abc import Sequence
from os import getpid
from pathlib import Path
from typing import Final, NotRequired, TypedDict

from std.collections import FrozenList, FrozenOrderedDict
from std.decode import decode_json
from std.effect import (
    Attribute,
    Cancelled,
    Defect,
    Ending,
    Exporter,
    Failed,
    Span,
    Succeeded,
    Tracer,
    scoped,
    settled,
)
from std.result import Err, Ok
from std.runtime import run
from std.schema import JsonValue
from std.telemetry import written

FIXTURE: Final = Path(__file__).parent / "fixtures" / "traces.jsonl"

TRACE: Final = "5b8efff798038103d269b633813fc60c"

SECOND: Final = 1_000_000_000

START: Final = 1_796_731_200 * SECOND

type Attributes = FrozenOrderedDict[str, Attribute]


def span(
    number: int,
    *,
    name: str,
    seconds: tuple[int, int],
    ending: Ending,
    attributes: Attributes,
) -> Span:
    started, ended = seconds
    return Span(
        trace_id=TRACE,
        span_id=f"{number:016x}",
        parent_id=None if number == 1 else f"{1:016x}",
        name=name,
        started_ns=START + started * SECOND,
        ended_ns=START + ended * SECOND,
        ending=ending,
        attributes=attributes,
    )


SPANS: Final = FrozenList((
    span(
        2,
        name="select",
        seconds=(1, 4),
        ending=Succeeded(),
        attributes=FrozenOrderedDict({
            "path": "src",
            "exact": True,
            "rows": 12,
            "ratio": 0.5,
            "spread": float("nan"),
        }),
    ),
    span(
        3,
        name="lock",
        seconds=(4, 5),
        ending=Failed(error="held"),
        attributes=FrozenOrderedDict({"error.type": "Held"}),
    ),
    span(
        4,
        name="wait",
        seconds=(5, 6),
        ending=Cancelled(),
        attributes=FrozenOrderedDict({"std.cancelled": True}),
    ),
    span(
        1,
        name="run",
        seconds=(0, 10),
        ending=Defect(exception=OSError()),
        attributes=FrozenOrderedDict({"error.type": "OSError"}),
    ),
))


def exported(exporter: Exporter) -> None:
    for each in SPANS:
        exporter.export(each)


def traces(root: Path) -> Path:
    return root / "librarian" / f"traces-{getpid()}.jsonl"


def test_written_appends_one_otlp_line_per_span(tmp_path: Path) -> None:
    result = run(scoped(written("librarian", root=tmp_path) >> exported))
    assert result == Ok(None)
    assert traces(tmp_path).read_text() == FIXTURE.read_text()


def test_written_appends_to_the_lines_already_written(tmp_path: Path) -> None:
    for _ in range(2):
        _ = run(scoped(written("librarian", root=tmp_path) >> exported))
    assert traces(tmp_path).read_text() == FIXTURE.read_text() * 2


class Written(TypedDict, extra_items=JsonValue):
    spanId: str
    parentSpanId: NotRequired[str]


class Scope(TypedDict, extra_items=JsonValue):
    spans: Sequence[Written]


class Resource(TypedDict, extra_items=JsonValue):
    scopeSpans: Sequence[Scope]


class Request(TypedDict, closed=True):
    resourceSpans: Sequence[Resource]


def linked(line: str) -> tuple[str, object]:
    match decode_json(line, schema=Request):
        case Ok(
            {
                "resourceSpans": [
                    {"scopeSpans": [{"spans": [{"spanId": span_id, **rest}]}]}
                ]
            }
        ):
            return span_id, rest.get("parentSpanId")
        case _:
            return "", None


def test_traced_work_writes_its_spans_under_the_service(tmp_path: Path) -> None:
    work = settled(Ok(1)).traced("inner").traced("outer")
    tracer = Tracer.built_by(written("librarian", root=tmp_path))
    assert run(tracer.provide(work)) == Ok(1)
    lines = traces(tmp_path).read_text().splitlines()
    (_, inner_parent), (outer, outer_parent) = map(linked, lines)
    assert (inner_parent, outer_parent) == (outer, None)


def test_written_fails_when_its_directory_cannot_be_made(
    tmp_path: Path,
) -> None:
    root = tmp_path / "file"
    _ = root.write_text("")
    result = run(scoped(written("librarian", root=root) >> exported))
    assert isinstance(result, Err)
    assert isinstance(result.error, OSError)
