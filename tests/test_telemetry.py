from collections.abc import Sequence
from functools import partial
from io import StringIO
from os import getpid
from pathlib import Path
from re import fullmatch
from typing import Final, Never, NotRequired, TypedDict, final

import pytest

from std.codec import as_type, decode_json
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Attribute,
    Cancelled,
    Failed,
    Span,
    SpanEnding,
    Succeeded,
    Tracer,
    TracerPort,
    effect,
    settled,
)
from std.record import record
from std.result import Defect, Err, Ok, Result
from std.runtime import run
from std.schema import JsonValue
from std.stream import scoped
from std.telemetry import exported_to, printed, written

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
    ending: SpanEnding,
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
        attributes=FrozenOrderedDict.of({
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
        ending=Failed(error_type="Held"),
        attributes=FrozenOrderedDict.of({"error.type": "Held"}),
    ),
    span(
        4,
        name="wait",
        seconds=(5, 6),
        ending=Cancelled(),
        attributes=FrozenOrderedDict.of({"std.cancelled": True}),
    ),
    span(
        1,
        name="run",
        seconds=(0, 10),
        ending=Defect(exception=OSError()),
        attributes=FrozenOrderedDict.of({"error.type": "OSError"}),
    ),
))


@effect
async def exported(exporter: TracerPort) -> Result[None, Never]:
    for each in SPANS:
        _ = await exporter(each)
    return Ok(None)


def traces_of(root: Path, service: str) -> Path:
    return root / service / f"traces-{getpid()}.jsonl"


def traces(root: Path) -> Path:
    return traces_of(root, "librarian")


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
    match decode_json(line) >> as_type[Request]:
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


def test_printed_writes_each_span_with_its_seconds_and_ending() -> None:
    file = StringIO()
    assert run(exported(printed(file))) == Ok(None)
    assert file.getvalue().splitlines() == [
        "select 3.000s",
        "lock 1.000s failed (Held)",
        "wait 1.000s cancelled",
        "run 10.000s failed (OSError)",
    ]


def test_printed_writes_nothing_until_its_effect_runs() -> None:
    file = StringIO()
    first, *_ = SPANS
    exporting = printed(file)(first)
    assert not file.getvalue()
    assert run(exporting) == Ok(None)
    assert file.getvalue() == "select 3.000s\n"


def test_printed_and_written_both_take_a_traced_step(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    built = written("app", root=tmp_path) >> partial(exported_to, printed())
    step = settled(Ok(1)).traced("step")
    assert run(Tracer.built_by(built).provide(step)) == Ok(1)
    err = capsys.readouterr().err
    assert fullmatch(r"step \d+\.\d{3}s\n", err) is not None
    assert len(traces_of(tmp_path, "app").read_text().splitlines()) == 1


@final
@record
class Refused: ...


def test_printed_names_the_error_of_a_failed_step(
    capsys: pytest.CaptureFixture[str],
) -> None:
    file = StringIO()
    tracer = Tracer.provides(printed(file))
    failed = settled(Err(Refused())).traced("step")
    assert run(tracer.provide(failed)) == Err(Refused())
    assert file.getvalue().endswith(" failed (Refused)\n")
    assert not capsys.readouterr().err
