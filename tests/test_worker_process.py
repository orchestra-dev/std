from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from copy import copy
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.command import CommandFailed, Finished
from std.effect import Cancelled, Span, Succeeded, TimedOut, Unset
from std.fields import Length, Pattern, Range
from std.result import Defect, Err, Ok, Partition
from std.schema import Malformed

VALUES: Final = FrozenList((
    FrozenList((1, "a")),
    FrozenOrderedSet(("b", "a")),
    FrozenOrderedDict((("b", 1), ("a", 2))),
    Ok(FrozenOrderedDict((("a", 1),))),
    Err(Malformed(message="bad")),
    Partition(values=FrozenList((1,)), errors=FrozenList(("e",))),
    Malformed(message="bad"),
    Length(least=1, most=2),
    Range(least=0.5),
    Pattern(regex="a+"),
    TimedOut(seconds=1.5),
    Cancelled(),
    Unset(name="HOME"),
    Span(
        trace_id="t",
        span_id="s",
        parent_id=None,
        name="step",
        started_ns=1,
        ended_ns=2,
        ending=Succeeded(),
        attributes=FrozenOrderedDict((("k", "v"),)),
    ),
    Finished(argv=FrozenList(("echo",)), stdout="hi", stderr=""),
    CommandFailed(argv=FrozenList(("false",)), status=1, stderr=""),
))


@pytest.fixture(scope="module")
def worker() -> Iterator[ProcessPoolExecutor]:
    with ProcessPoolExecutor(max_workers=1) as pool:
        yield pool


@pytest.mark.parametrize("value", VALUES, ids=repr)
def test_values_cross_to_a_worker_process_unchanged(
    value: object, worker: ProcessPoolExecutor
) -> None:
    assert worker.submit(copy, value).result() == value


def test_ordered_values_keep_their_order_in_a_worker_process(
    worker: ProcessPoolExecutor,
) -> None:
    table = FrozenOrderedDict((("b", 1), ("a", 2)))
    received = worker.submit(copy, table).result()
    assert FrozenList(received.items()) == FrozenList(table.items())


def test_a_defect_crosses_to_a_worker_process_with_its_exception(
    worker: ProcessPoolExecutor,
) -> None:
    defect = Defect(exception=ValueError("lost"))
    assert repr(worker.submit(copy, defect).result()) == repr(defect)
