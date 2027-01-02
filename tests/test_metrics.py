from datetime import UTC, datetime
from os import getpid
from pathlib import Path
from typing import Final, assert_type
lazy from collections.abc import Mapping

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Clock, Effect, Environment, Tracer, Unset, settled
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.schema import Malformed
from std.stream import streamed
from std.telemetry import Metric, counter, gauge, write_metrics, written

FIXTURE: Final = Path(__file__).parent / "fixtures" / "metrics.jsonl"
START: Final = datetime(2026, 12, 8, 12, 1, 0, 123456, tzinfo=UTC)


def metrics(root: Path) -> Path:
    return root / "standards" / f"metrics-{getpid()}.jsonl"


def survivor(item: tuple[str, int]) -> Metric:
    name, count = item
    return gauge(
        "mutation.survivors",
        count,
        attributes={
            "repo": "std",
            "part": ".",
            "language": "python",
            "function": name,
        },
    )


def test_one_batch_groups_points_and_uses_one_timestamp(tmp_path: Path) -> None:
    tags = {"spread": float("nan"), "cached": True, "rows": 2}
    points = (
        survivor(("decode", 3)),
        counter("checks.runs", delta=1),
        survivor(("render", 0)),
        gauge("checks.change", -0.5, attributes=tags),
    )
    work = streamed(points) ^ write_metrics("standards")
    _ = assert_type(
        work, Effect[None, Malformed | OSError | Unset, Clock | Environment]
    )
    tags.clear()
    root = tmp_path / ".local" / "share" / "telemetry"
    assert not root.exists()
    traced = Tracer.built_by(written("standards")).provide(work.traced("run"))
    assert (
        traced
        > run(environment={"HOME": str(tmp_path)}, clock=TestClock(start=START))
    ) == Ok(None)
    assert metrics(root).read_text() == FIXTURE.read_text()
    trace = root / "standards" / f"traces-{getpid()}.jsonl"
    assert '"name":"run"' in trace.read_text()


def test_survivor_pipeline_appends_only_complete_batches(
    tmp_path: Path,
) -> None:
    counts = FrozenOrderedDict.of({"decode": 3, "render": 0})
    work = FrozenList.of(counts.items()) >> survivor ^ write_metrics(
        "standards", root=tmp_path
    )
    assert (work > run(environment={}, clock=TestClock())) == Ok(None)
    first = metrics(tmp_path).read_text()
    assert len(first.splitlines()) == 1
    assert (work > run(environment={}, clock=TestClock())) == Ok(None)
    assert metrics(tmp_path).read_text() == first * 2


@pytest.mark.parametrize("environment", [{}, {"HOME": ""}, {"HOME": "."}])
def test_telemetry_needs_an_absolute_home_by_default(
    environment: Mapping[str, str],
) -> None:
    count = Ok(counter("runs", delta=0))
    work = settled(count) ^ write_metrics("standards")
    missing = Err(Unset(name="HOME"))
    assert (work > run(environment=environment)) == missing
    assert (written("standards") > run(environment=environment)) == missing


def test_one_reading_can_be_written_without_home(tmp_path: Path) -> None:
    count = Ok(counter("runs", delta=0))
    work = settled(count) ^ write_metrics("standards", root=tmp_path)
    traced = Tracer.built_by(written("standards", root=tmp_path)).provide(
        work.traced("run")
    )
    assert (traced > run(environment={})) == Ok(None)
    assert '"asInt":"0"' in metrics(tmp_path).read_text()


def test_an_empty_stream_never_opens_the_destination(tmp_path: Path) -> None:
    empty = streamed(FrozenList[Metric]())
    assert (empty ^ write_metrics("standards") > run(environment={})) == Ok(
        None
    )
    assert (empty ^ write_metrics("standards", root=tmp_path) > run) == Ok(None)
    assert not metrics(tmp_path).parent.exists()


@pytest.mark.parametrize(
    "bad",
    [
        counter("runs", delta=-1),
        counter("runs", delta=float("inf")),
        gauge("change", float("nan")),
        counter("runs", delta=True),
        gauge("change", 1 << 63),
        gauge("change", -(1 << 63) - 1),
        gauge("change", 1, attributes={"rows": 10**4500}),
        counter("temperature", delta=1),
    ],
)
def test_invalid_metric_refuses_the_whole_batch(
    tmp_path: Path,
    bad: Metric,
) -> None:
    points = streamed((gauge("temperature", -3), bad))
    result = points ^ write_metrics("standards", root=tmp_path) > run
    assert isinstance(result, Err)
    assert isinstance(result.error, Malformed)
    assert bad.name in result.error.message
    assert not metrics(tmp_path).parent.exists()


def checked(count: int) -> Result[Metric, str]:
    return Ok(gauge("ready", count)) if count else Err("failed to read")


def test_an_upstream_failure_skips_the_write(tmp_path: Path) -> None:
    work = streamed((1, 0)) >> checked ^ write_metrics(
        "standards", root=tmp_path
    )
    _ = assert_type(
        work,
        Effect[None, str | Malformed | OSError | Unset, Clock | Environment],
    )
    assert (work > run) == Err("failed to read")
    assert not metrics(tmp_path).parent.exists()


def test_open_failure_stays_an_os_error(tmp_path: Path) -> None:
    metrics(tmp_path).mkdir(parents=True)
    points = streamed((gauge("ready", 1),))
    result = points ^ write_metrics("standards", root=tmp_path) > run
    assert isinstance(result, Err)
    assert isinstance(result.error, OSError)


def test_a_service_name_cannot_redirect_a_write(tmp_path: Path) -> None:
    root = tmp_path / "telemetry"
    for name in ("", ".", "..", "../other", str(tmp_path / "other"), "a\0b"):
        work = streamed((gauge("ready", 1),)) ^ write_metrics(name, root=root)
        result = work > run
        assert isinstance(result, Err)
        assert isinstance(result.error, OSError)
    assert not any(tmp_path.iterdir())
