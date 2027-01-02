from asyncio import AbstractEventLoop, Queue, get_running_loop, sleep
from collections.abc import Mapping
from functools import partial
from string import hexdigits
from traceback import format_exception
from typing import Never, assert_type, final

import pytest

from std import _subscription
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import (
    Cancelled,
    Effect,
    Failed,
    Scope,
    Span,
    Steps,
    Succeeded,
    TimedOut,
    Tracer,
    annotated,
    collected,
    do,
    effect,
)
from std.record import error
from std.result import Defect, Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import streamed
from std.telemetry import exported_to
lazy from std.collections import OrderedSequence

type Spans = Queue[Span]


@effect
async def queued(span: Span, *, spans: Spans) -> Result[None, Never]:
    await sleep(0)
    return Ok(spans.put_nowait(span))


@final
@error
class BrokenError(Exception):
    reason: str


def read(spans: Spans) -> OrderedSequence[Span]:
    return FrozenList.of(spans.get_nowait() for _ in range(spans.qsize()))


def recorded[T, E](
    found: Effect[T, E, Tracer],
) -> tuple[Result[T, E], Spans]:
    spans: Spans = Queue()
    return Tracer.provides(partial(queued, spans=spans)).provide(
        found
    ) > run, spans


@effect
async def halved(number: int) -> Result[int, str]:
    if number % 2:
        return await sleep(0, Err(f"{number} is odd"))
    return await sleep(0, Ok(number // 2))


@effect
async def broken() -> Result[int, str]:
    await sleep(0)
    raise BrokenError(reason="closed")


@effect
async def stalled() -> Result[int, str]:
    return await sleep(3600, Ok(0))


def is_hex(text: str, *, length: int) -> bool:
    return len(text) == length and all(digit in hexdigits for digit in text)


def test_traced_exports_one_span_ending_in_success() -> None:
    result, spans = recorded(
        halved(4).traced("halve", attributes={"number": 4, "exact": True})
    )
    [span] = read(spans)
    assert (result, span.name, span.ending, span.parent_id) == (
        Ok(2),
        "halve",
        Succeeded(),
        None,
    )
    assert span.attributes == FrozenOrderedDict.of({"number": 4, "exact": True})
    assert is_hex(span.trace_id, length=32)
    assert is_hex(span.span_id, length=16)
    assert 0 < span.started_ns <= span.ended_ns


def test_a_failure_ends_its_span_failed_with_its_type() -> None:
    result, spans = recorded(halved(3).traced("halve"))
    [span] = read(spans)
    assert (result, span.ending, span.attributes) == (
        Err("3 is odd"),
        Failed(error_type="str"),
        FrozenOrderedDict.of({"error.type": "str"}),
    )


def test_an_exception_ends_its_span_as_a_defect_and_raises() -> None:
    spans: Spans = Queue()
    traced = Tracer.provides(partial(queued, spans=spans)).provide(
        broken().traced("break")
    )
    with pytest.raises(BrokenError):
        _ = traced > run
    [span] = read(spans)
    assert (span.ending, span.attributes) == (
        Defect(exception=BrokenError(reason="closed")),
        FrozenOrderedDict.of({"error.type": "BrokenError"}),
    )


def test_a_span_cancelled_by_limited_ends_cancelled() -> None:
    result, spans = recorded(stalled().traced("stall").limited(seconds=0.01))
    [span] = read(spans)
    assert (result, span.ending, span.attributes) == (
        Err(TimedOut(seconds=0.01)),
        Cancelled(),
        FrozenOrderedDict.of({"std.cancelled": True}),
    )


type ExportFailures = Queue[tuple[object, object]]


@effect
async def failed_export(span: Span) -> Result[None, Never]:
    await sleep(0)
    raise BrokenError(reason=span.name)


def failed_export_factory(span: Span) -> Effect[None, Never]:
    raise BrokenError(reason=span.name)


def reported(
    _: AbstractEventLoop,
    context: Mapping[str, object],
    *,
    failures: ExportFailures,
) -> None:
    failures.put_nowait((context.get("span"), context.get("exception")))


@effect
async def observing_exports[T, E](
    work: Effect[T, E],
    failures: ExportFailures,
) -> Result[T, E]:
    loop = get_running_loop()
    original = loop.get_exception_handler()
    loop.set_exception_handler(partial(reported, failures=failures))
    try:
        return await work
    finally:
        loop.set_exception_handler(original)


def test_exporter_factory_failure_preserves_a_success() -> None:
    failures: ExportFailures = Queue()
    work = Tracer.provides(failed_export_factory).provide(
        halved(4).traced("halve")
    )
    assert (observing_exports(work, failures) > run) == Ok(2)
    span, exception = failures.get_nowait()
    assert isinstance(span, Span)
    assert (span.name, span.ending, exception) == (
        "halve",
        Succeeded(),
        BrokenError(reason="halve"),
    )


def test_exporters_receive_the_same_span_in_order_across_failures() -> None:
    events: ExportFailures = Queue()

    @effect
    async def received(span: Span, *, name: str) -> Result[None, Never]:
        await sleep(0)
        return Ok(events.put_nowait((span, name)))

    ports = exported_to(
        partial(received, name="first"),
        failed_export_factory,
        failed_export,
        partial(received, name="last"),
    )
    work = Tracer.provides(ports).provide(halved(3).traced("halve"))
    assert (observing_exports(work, events) > run) == Err("3 is odd")
    span, name = events.get_nowait()
    assert isinstance(span, Span)
    assert (span.ending, name) == (Failed(error_type="str"), "first")
    for expected in (
        BrokenError(reason="halve"),
        BrokenError(reason="halve"),
        "last",
    ):
        delivered, outcome = events.get_nowait()
        assert delivered is span
        assert outcome == expected
    assert events.empty()


def test_direct_composite_export_reports_failures_and_finishes() -> None:
    result, sent = recorded(halved(4).traced("halve"))
    assert result == Ok(2)
    [span] = read(sent)
    failures: ExportFailures = Queue()
    ports = exported_to(failed_export, partial(queued, spans=sent))
    assert (observing_exports(ports(span), failures) > run) == Ok(None)
    assert failures.get_nowait() == (span, BrokenError(reason="halve"))
    assert failures.empty()
    assert read(sent) == (span,)


def test_exporter_failure_preserves_a_stream_result() -> None:
    failures: ExportFailures = Queue()
    work = Tracer.provides(failed_export).provide(
        (streamed((4,)) >> halved).traced("numbers") ^ FrozenList
    )
    assert (observing_exports(work, failures) > run) == Ok(FrozenList(2))
    span, exception = failures.get_nowait()
    assert isinstance(span, Span)
    assert (span.name, span.ending, exception) == (
        "numbers",
        Succeeded(),
        BrokenError(reason="numbers"),
    )


def test_exporter_failure_preserves_a_stream_typed_error() -> None:
    failures: ExportFailures = Queue()
    work = Tracer.provides(failed_export).provide(
        (streamed((3,)) >> halved).traced("numbers") ^ FrozenList
    )
    assert (observing_exports(work, failures) > run) == Err("3 is odd")
    span, exception = failures.get_nowait()
    assert isinstance(span, Span)
    assert (span.ending, exception) == (
        Failed(error_type="str"),
        BrokenError(reason="numbers"),
    )


def test_exporter_failure_preserves_the_body_exception_and_traceback() -> None:
    failures: ExportFailures = Queue()
    spans: Spans = Queue()
    ports = exported_to(failed_export, partial(queued, spans=spans))
    work = Tracer.provides(ports).provide(broken().traced("break"))
    with pytest.raises(BrokenError) as raised:
        _ = observing_exports(work, failures) > run
    span, exception = failures.get_nowait()
    assert isinstance(span, Span)
    assert (span.ending, raised.value, exception) == (
        Defect(exception=raised.value),
        BrokenError(reason="closed"),
        BrokenError(reason="break"),
    )
    assert "in broken" in "".join(format_exception(raised.value))
    assert read(spans) == (span,)


def test_exporter_failure_preserves_host_cancellation() -> None:
    failures: ExportFailures = Queue()
    spans: Spans = Queue()
    ports = exported_to(failed_export, partial(queued, spans=spans))
    work = Tracer.provides(ports).provide(
        streamed(stalled()).traced("stall") ^ FrozenList
    )
    limited = observing_exports(work, failures).limited(seconds=1)
    assert (limited > run(clock=TestClock())) == Err(TimedOut(seconds=1))
    span, exception = failures.get_nowait()
    assert isinstance(span, Span)
    assert (span.ending, exception) == (
        Cancelled(),
        BrokenError(reason="stall"),
    )
    assert read(spans) == (span,)


@do
def quartered(number: int) -> Steps[int, str, Tracer]:
    half = yield from halved(number).traced("first")
    yield from annotated({"half": half})
    quarter = yield from halved(half).traced("second")
    return quarter


def test_spans_in_a_do_block_nest_under_the_enclosing_span() -> None:
    result, spans = recorded(quartered(8).traced("quarter"))
    first, second, outer = read(spans)
    assert (result, first.name, second.name, outer.name) == (
        Ok(2),
        "first",
        "second",
        "quarter",
    )
    assert (first.parent_id, second.parent_id, outer.parent_id) == (
        outer.span_id,
        outer.span_id,
        None,
    )
    assert {first.trace_id, second.trace_id} == {outer.trace_id}
    assert first.span_id not in {second.span_id, outer.span_id}
    assert second.span_id != outer.span_id


def test_annotated_adds_to_the_enclosing_span() -> None:
    _, spans = recorded(
        quartered(8).traced("quarter", attributes={"number": 8})
    )
    *_, outer = read(spans)
    assert outer.attributes == FrozenOrderedDict.of({"number": 8, "half": 4})


def test_spans_on_both_sides_of_and_nest_under_the_enclosing_span() -> None:
    @do
    def right() -> Steps[int, str, Tracer]:
        yield from annotated({"side": "right"})
        half = yield from halved(6).traced("right")
        return half

    both = halved(4).traced("left") & right()
    result, spans = recorded(both.traced("both"))
    *children, outer = read(spans)
    assert (result, outer.attributes) == (
        Ok((2, 3)),
        FrozenOrderedDict.of({"side": "right"}),
    )
    assert {child.name for child in children} == {"left", "right"}
    assert {child.parent_id for child in children} == {outer.span_id}
    assert {child.trace_id for child in children} == {outer.trace_id}


def test_gathered_spans_nest_under_the_enclosing_span() -> None:
    together = collected(halved(number).traced("halve") for number in (2, 4))
    _, spans = recorded(together.traced("all"))
    *children, outer = read(spans)
    assert FrozenList.of(child.parent_id for child in children) == FrozenList(
        outer.span_id, outer.span_id
    )


@do
def forked_halving(number: int) -> Steps[int, str | Cancelled, Tracer | Scope]:
    fork = yield from halved(number).traced("forked").forked()
    joined = yield from fork.joined()
    return joined


def test_a_forked_span_nests_under_the_span_that_forked_it() -> None:
    traced = forked_halving(4).traced("forking")
    result, spans = recorded(_subscription.effect_scope(traced))
    forked, forking = read(spans)
    assert (result, forked.name, forking.name) == (Ok(2), "forked", "forking")
    assert (forked.parent_id, forked.trace_id) == (
        forking.span_id,
        forking.trace_id,
    )


def test_annotated_outside_a_span_exports_nothing() -> None:
    result, spans = recorded(annotated({"lost": True}))
    assert (result, read(spans)) == (Ok(None), FrozenList[Span]())


def test_a_later_span_beside_an_ended_one_is_not_its_child() -> None:
    def second_half(number: int) -> Effect[int, str, Tracer]:
        return halved(number).traced("second")

    _, spans = recorded(halved(4).traced("first") >> second_half)
    first, second = read(spans)
    assert (first.parent_id, second.parent_id) == (None, None)
    assert first.trace_id != second.trace_id


type HalfNeedingTracer = Effect[int, str, Tracer]
type HalfNeedingNothing = Effect[int, str, Never]
type AnnotationNeedingTracer = Effect[None, Never, Tracer]


def test_traced_requires_a_tracer_until_one_is_provided() -> None:
    traced = halved(4).traced("halve")
    spans = Queue[Span]()
    provided = Tracer.provides(partial(queued, spans=spans)).provide(traced)
    _ = assert_type(traced, HalfNeedingTracer)
    _ = assert_type(provided, HalfNeedingNothing)
    _ = assert_type(annotated({"lost": True}), AnnotationNeedingTracer)
