from asyncio import Queue
from collections.abc import Iterator
from dataclasses import field
from importlib.resources import files
from pathlib import Path
from sys import executable
from typing import Final, assert_type, final

from nodejs_wheel.executable import call_node

from std.codec import Json, Utf8, encode
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.command import (
    INHERIT,
    checked,
    executed,
    status_of,
)
from std.consumers import Empty, collect, maximum
from std.effect import Effect, Environment, Unset, settled, variable
from std.files import file_lines, read, temp_directory, write
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, PipelineWriter, Stream, each, pipe, streamed
from tests.test_collections import TESTS, TYPE_CHECK_BUDGET_SECONDS
from tests.test_consumers import parse

parse_step: Final = Pipeline(parse)


def test_operator_aware_start() -> None:
    rows = ("4", "7")
    _ = assert_type(parse_step, Pipeline[str, int, ValueError])
    assert (
        ("17" >> parse_step > run)
        == ("17" >> pipe >> parse_step > run)
        == Ok(17)
    )
    direct = rows >> parse_step ^ maximum() > run
    fallback = rows >> pipe >> parse_step ^ maximum() > run
    assert (
        assert_type(direct, Result[int, ValueError | Empty])
        == fallback
        == Ok(7)
    )

    empty: tuple[str, ...] = ()
    assert (empty >> parse_step ^ maximum() > run) == Err(Empty())
    assert (empty >> pipe >> parse_step ^ maximum() > run) == Err(Empty())

    bad = ("4", "bad")
    failed = bad >> parse_step ^ maximum() > run
    explicit_failure = bad >> pipe >> parse_step ^ maximum() > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)
    assert isinstance(explicit_failure, Err)
    assert isinstance(explicit_failure.error, ValueError)
    assert failed.error.args == explicit_failure.error.args
    assert (bad >> parse_step ^ maximum() | Ok(-1) > run) == Ok(-1)
    assert (bad >> pipe >> parse_step ^ maximum() | Ok(-1) > run) == Ok(-1)


def test_plain_step_after_operator_aware_start() -> None:
    rows = ("4", "-7")
    assert (rows >> parse_step >> abs ^ maximum() > run) == Ok(7)


def test_precedence_and_recovery() -> None:
    rows = ("4", "7")
    result = rows >> pipe >> parse ^ maximum() | Ok(-1) > run
    assert assert_type(result, Ok[int]) == Ok(7)

    invalid = ("4", "bad")
    recovered = invalid >> pipe >> parse ^ maximum() | Ok(-1) > run
    assert recovered == Ok(-1)

    empty: tuple[str, ...] = ()
    missing = empty >> pipe >> parse ^ maximum() > run
    assert assert_type(missing, Result[int, ValueError | Empty]) == Err(Empty())


def test_single_inputs_and_reusable_plan(tmp_path: Path) -> None:
    path = tmp_path / "payload"
    plan = path >> read(bytes)
    _ = assert_type(plan, Effect[bytes, OSError])
    assert isinstance(plan > run, Err)
    _ = path.write_bytes(b"first")
    assert (plan > run) == Ok(b"first")
    _ = path.write_bytes(b"second")
    assert (path >> read(bytes) > run) == Ok(b"second")
    assert (path >> pipe >> read(bytes) > run) == Ok(b"second")
    assert (plan > run) == Ok(b"second")
    assert (b"data" >> pipe >> len > run) == Ok(4)


def test_binary_write_accepts_raw_and_upstream_bytes(tmp_path: Path) -> None:
    source = tmp_path / "source"
    snapshot = tmp_path / "snapshot"
    publish = write(bytes, mode="replace") >> snapshot
    _ = assert_type(publish, Pipeline[bytes, None, OSError])
    copy = source >> read(bytes) >> write(bytes, mode="replace") >> snapshot
    _ = assert_type(copy, Effect[None, OSError])
    assert isinstance(copy > run, Err)
    assert not snapshot.exists()
    _ = source.write_bytes(b"updated")
    assert (copy > run) == Ok(None)
    assert snapshot.read_bytes() == b"updated"
    clear = b"" >> publish
    _ = assert_type(clear, Effect[None, OSError])
    assert snapshot.read_bytes() == b"updated"
    assert (clear > run) == Ok(None)
    assert snapshot.read_bytes() == b""


def test_binary_write_composes_with_a_reusable_step(tmp_path: Path) -> None:
    target = tmp_path / "snapshot"
    copy = read(bytes) >> write(bytes, mode="replace") >> target
    _ = assert_type(copy, Pipeline[Path, None, OSError])
    first, second = tmp_path / "first", tmp_path / "second"
    _ = first.write_bytes(b"one")
    _ = second.write_bytes(b"two")
    assert (first >> copy > run) == Ok(None)
    assert target.read_bytes() == b"one"
    assert (second >> copy > run) == Ok(None)
    assert target.read_bytes() == b"two"


def test_each_stream_item_appends_one_payload(tmp_path: Path) -> None:
    target = tmp_path / "log"
    append = write(bytes, mode="append")
    log = streamed((b"one", b"two")) >> append >> target
    _ = assert_type(log, Stream[None, OSError])
    assert not target.exists()
    assert (log ^ collect() > run) == Ok(FrozenList((None, None)))
    assert target.read_bytes() == b"onetwo"
    more = (b"three", b"four") >> append >> target
    _ = assert_type(more, Stream[None, OSError])
    assert (more ^ collect() > run) == Ok(FrozenList((None, None)))
    assert (FrozenList((b"five",)) >> append >> target ^ collect() > run) == Ok(
        FrozenList((None,))
    )
    assert target.read_bytes() == b"onetwothreefourfive"


def encoded_row(row: tuple[str, int]) -> bytes:
    name, number = row
    return f"{name}={number}\n".encode()


def test_a_named_writer_streams_tuple_rows_in_either_binding_order(
    tmp_path: Path,
) -> None:
    target = tmp_path / "report"
    report = Pipeline(encoded_row) >> write(bytes, mode="append")
    _ = assert_type(report, PipelineWriter[tuple[str, int], Path, OSError])
    rows = (("one", 1), ("two", 2))
    first = rows >> report >> target
    _ = assert_type(first, Stream[None, OSError])
    assert (first ^ collect() > run) == Ok(FrozenList((None, None)))
    second = FrozenList(rows) >> (report >> target)
    _ = assert_type(second, Stream[None, OSError])
    assert (second ^ collect() > run) == Ok(FrozenList((None, None)))
    assert target.read_bytes() == b"one=1\ntwo=2\none=1\ntwo=2\n"


def encoded_digit(digit: int) -> bytes:
    return str(digit).encode()


def test_a_named_writer_takes_a_range_as_a_stream(tmp_path: Path) -> None:
    target = tmp_path / "digits"
    digits = Pipeline(encoded_digit) >> write(bytes, mode="append")
    log = range(3) >> digits >> target
    _ = assert_type(log, Stream[None, OSError])
    assert (log ^ collect() > run) == Ok(FrozenList((None, None, None)))
    assert target.read_bytes() == b"012"


def test_a_failed_source_skips_publication(tmp_path: Path) -> None:
    target = tmp_path / "snapshot"
    publish = write(bytes, mode="replace")
    ready = Ok(b"ready") >> publish >> target
    _ = assert_type(ready, Effect[None, OSError])
    assert (ready > run) == Ok(None)
    skipped = Err("absent") >> publish >> target
    _ = assert_type(skipped, Effect[None, str | OSError])
    assert (skipped > run) == Err("absent")
    planned = variable("VALUE") >> encode(Utf8) >> publish >> target
    _ = assert_type(
        planned, Effect[None, OSError | Unset | Malformed, Environment]
    )
    assert run(planned, environment={}) == Err(Unset(name="VALUE"))
    assert target.read_bytes() == b"ready"


def test_a_composed_write_accepts_encoded_values(tmp_path: Path) -> None:
    target = tmp_path / "record"
    save = encode(Utf8) >> write(bytes) >> target
    _ = assert_type(save, Pipeline[str, None, OSError | Malformed])
    assert ("record" >> save > run) == Ok(None)
    assert target.read_bytes() == b"record"


@final
@record
class Label:
    text: str


def label_size(label: Label) -> int:
    return len(label.text)


def test_records_and_existing_sources() -> None:
    label = Label(text="ready")
    assert (label >> pipe >> label_size > run) == Ok(5)
    measure = Pipeline(label_size)
    assert (label >> measure > run) == Ok(5)
    source = streamed((1, 2))
    assert (source >> pipe) is source
    work = settled(Ok(2))
    assert (work >> pipe) is work
    assert (Ok("7") >> pipe >> parse > run) == Ok(7)
    assert (Err("stop") >> pipe > run) == Err("stop")


@final
@record
class Job:
    name: str = field(kw_only=False)

    def __call__(self, number: int) -> str:
        return f"{self.name}-{number}"


def test_a_callable_record_is_data_unless_made_a_step() -> None:
    seen = Queue[Job]()

    @Pipeline
    def label(job: Job) -> str:
        seen.put_nowait(job)
        return job.name

    job = Job(name="build")
    direct = job >> label
    _ = assert_type(direct, Effect[str])
    assert type(direct) is Effect
    assert seen.empty()
    assert (direct > run) == (job >> pipe >> label > run) == Ok("build")
    assert seen.get_nowait() is seen.get_nowait() is job
    explicit = Pipeline(job) >> len
    _ = assert_type(explicit, Pipeline[int, int])
    assert (3 >> explicit > run) == Ok(7)


def test_a_writer_accepts_a_callable_record_in_either_order(
    tmp_path: Path,
) -> None:
    job = Job(name="build")
    writer = write(Json(Job))
    output = tmp_path / "job"
    direct = job >> writer >> output
    bound = job >> (writer >> output)
    _ = assert_type(direct, Effect[None, OSError | Malformed])
    _ = assert_type(bound, Effect[None, OSError | Malformed])
    assert type(direct) is type(bound) is Effect
    for plan in (direct, bound, job >> pipe >> writer >> output):
        assert not output.exists()
        assert (plan > run) == Ok(None)
        assert (output >> read(Json(Job)) > run) == Ok(job)
        output.unlink()


def test_a_record_class_still_composes_as_a_constructor(tmp_path: Path) -> None:
    def name(job: Job) -> str:
        return job.name

    label = Job >> Pipeline(name)
    _ = assert_type(label, Pipeline[str, str])
    assert ("build" >> label > run) == Ok("build")
    save = Job >> write(Json(Job))
    _ = assert_type(save, PipelineWriter[str, Path, OSError | Malformed])
    target = tmp_path / "job"
    assert ("check" >> save >> target > run) == Ok(None)
    assert (target >> read(Json(Job)) > run) == Ok(Job(name="check"))


@final
@record
class Report:
    name: str
    rows: FrozenList[str]

    def __iter__(self) -> Iterator[str]:
        return iter(self.rows)

    def __len__(self) -> int:
        return len(self.rows)

    def __contains__(self, item: object) -> bool:
        return item in self.rows


@Pipeline
def summarize(report: Report) -> str:
    return f"{report.name} ({len(report)})"


def test_a_collection_record_enters_the_pipeline_as_one_value() -> None:
    report = Report(name="checks", rows=FrozenList(("4", "7")))
    summary = report >> summarize
    source = report >> pipe
    _ = assert_type(summary, Effect[str])
    _ = assert_type(source, Effect[Report])
    assert (summary > run) == (source >> summarize > run) == Ok("checks (2)")
    items = streamed(report) >> parse_step
    _ = assert_type(items, Stream[int, ValueError])
    assert (
        (items ^ collect() > run)
        == (report.rows >> parse_step ^ collect() > run)
        == Ok(FrozenList((4, 7)))
    )


def test_an_empty_collection_record_still_runs_the_writer(
    tmp_path: Path,
) -> None:
    report = Report(name="checks", rows=FrozenList())
    target = tmp_path / "summary"
    save = summarize >> write(str, mode="append")
    work = report >> save >> target
    _ = assert_type(work, Effect[None, OSError | Malformed])
    assert not target.exists()
    assert (work > run) == Ok(None)
    assert target.read_text() == "checks (0)"
    assert (streamed(report) ^ collect() > run) == Ok(FrozenList())


def nonempty_lines(text: str) -> Iterator[str]:
    return (line for line in text.splitlines() if line)


def test_a_step_can_create_a_fresh_iterator_on_every_run() -> None:
    numbers = Pipeline(nonempty_lines) >> each(parse_step)
    _ = assert_type(numbers, Pipeline[str, FrozenList[int], ValueError])
    work = "4\n\n7" >> numbers
    invalid = "4\nbad\n7" >> numbers
    for _ in range(2):
        assert (work > run) == Ok(FrozenList((4, 7)))
        failure = invalid > run
        assert isinstance(failure, Err)
        assert isinstance(failure.error, ValueError)


def test_existing_stream(tmp_path: Path) -> None:
    source = tmp_path / "numbers"
    _ = source.write_text("4\n7\n")
    result = file_lines(source) >> pipe >> parse ^ maximum() > run
    assert result == Ok(7)


def test_named_file_pipeline_parses_each_line_and_retains_errors(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "a", tmp_path / "b"
    paths = FrozenList((first, second))
    numbers = file_lines >> parse_step
    inline = paths >> file_lines >> parse
    grouped = paths >> numbers
    wrapped = paths >> (Pipeline(file_lines) >> parse)
    _ = assert_type(inline, Stream[int, OSError | Malformed | ValueError])
    _ = assert_type(grouped, Stream[int, OSError | Malformed | ValueError])
    _ = assert_type(wrapped, Stream[int, OSError | Malformed | ValueError])
    _ = first.write_text("4\n7\n")
    _ = second.write_text("2\n")
    for work in (inline, grouped, wrapped):
        assert (work ^ collect() > run) == Ok(FrozenList((4, 7, 2)))
    _ = second.write_text("bad\n")
    invalid = grouped ^ collect() > run
    assert isinstance(invalid, Err)
    assert isinstance(invalid.error, ValueError)
    second.unlink()
    missing = grouped ^ collect() > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)


def test_grouped_file_writer_binds_each_line_in_either_order(
    tmp_path: Path,
) -> None:
    keys = tmp_path / "keys"
    output = tmp_path / "log"
    _ = keys.write_text("FIRST\nSECOND\n")
    paths = (keys,)
    append = write(str, mode="append")
    save = Pipeline(file_lines) >> variable >> append
    inline = paths >> Pipeline(file_lines) >> variable >> append >> output
    named = paths >> save >> output
    bound = paths >> (save >> output)
    _ = assert_type(
        named, Stream[None, OSError | Unset | Malformed, Environment]
    )
    _ = assert_type(
        bound, Stream[None, OSError | Unset | Malformed, Environment]
    )
    for work in (inline, named, bound):
        assert not output.exists()
        assert run(
            work ^ collect(), environment={"FIRST": "a", "SECOND": "b"}
        ) == Ok(FrozenList((None, None)))
        assert output.read_text() == "ab"
        output.unlink()


def test_streaming_lines_directly_to_a_writer_keeps_io_failures(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    output = tmp_path / "output"
    append = write(str, mode="append")
    joined = Pipeline(file_lines) >> append
    work = (source,) >> joined >> output
    _ = assert_type(work, Stream[None, OSError | Malformed])
    _ = assert_type(
        (source,) >> (file_lines >> append) >> output,
        Stream[None, OSError | Malformed],
    )
    failure = work ^ collect() > run
    assert isinstance(failure, Err)
    assert isinstance(failure.error, FileNotFoundError)
    assert not output.exists()


def build(directory: Path) -> Result[str, str]:
    return Ok("built") if directory.is_dir() else Err("stage missing")


def refuse(directory: Path) -> Result[str, str]:
    return Err("build failed") if directory.is_dir() else Err("stage missing")


def test_scope_closes_after_success_and_failure(tmp_path: Path) -> None:
    stage = temp_directory(inside=tmp_path)
    result = stage >> pipe >> build > run
    assert result == Ok("built")
    assert list(tmp_path.iterdir()) == []

    failed = stage >> pipe >> refuse > run
    assert failed == Err("build failed")
    assert list(tmp_path.iterdir()) == []


def check_invalid_schedules(report: str) -> None:
    assert '"Schedule[Random]" is not assignable to "Schedule[Never]"' in report
    assert (
        'Type "Effect[int, str, Random]" is not assignable to declared type "Effect[int, str, Never]"'
        in report
    )
    assert (
        'Method "steps" overrides class "Schedule" in an incompatible manner'
        in report
    )
    assert (
        'Type "Effect[FrozenList[float], Never, Random]" is not assignable'
        in report
    )
    assert (
        'Operator "^" not supported for types "Schedule[Random]" and "FindWhere[str, NoMatch]"'
        in report
    )


def check_invalid_operators(report: str) -> None:
    assert report.count('Operator ">" not supported') == 17
    assert report.count('Operator ">>" not supported') == 57
    assert report.count('No overloads for "streamed"') == 3


def check_invalid_settings(report: str) -> None:
    assert report.count("Expected 0 positional arguments") == 4
    assert 'No parameter named "widht"' in report
    assert 'cannot be assigned to parameter "suffix"' in report


def test_type_checker_rejects_invalid_pipelines(tmp_path: Path) -> None:
    fixture = TESTS / "fixtures" / "invalid_pipeline.txt"
    module = tmp_path / "invalid_pipeline.py"
    _ = module.write_text(fixture.read_text())
    assert (
        (
            executed((executable, str(module)), stdout=INHERIT, stderr=INHERIT)
            >> status_of
        )
        > run
    ) == Ok(0)
    checked = call_node(
        str(files("basedpyright") / "index.js"),
        "--pythonpath",
        executable,
        str(module),
        cwd=TESTS.parent,
        return_completed_process=True,
        timeout=TYPE_CHECK_BUDGET_SECONDS,
        capture_output=True,
        text=True,
    )
    assert isinstance(checked.stdout, str)
    printed = "\n".join(
        line
        for line in checked.stdout.splitlines()
        if not line.startswith("::")
    )
    assert printed.count('cannot be assigned to parameter "argv"') == 5
    assert 'cannot be assigned to parameter "env_add"' in printed
    assert printed.count("is not callable") == 8
    check_invalid_schedules(printed)
    check_invalid_operators(printed)
    check_invalid_settings(printed)
    assert 'No parameter named "found"' in printed
    assert printed.count('cannot be assigned to parameter "writer"') == 2
    assert printed.count('No overloads for "__call__"') == 4
    assert printed.count('No overloads for "__getitem__"') == 6
    assert printed.count('No overloads for "read"') == 2
    assert printed.count('No overloads for "write"') == 1
    assert 'in function "encode"' in printed


def test_frozen_collection_starts() -> None:
    rows = FrozenList(("4", "7"))
    parsed = rows >> parse
    _ = assert_type(parsed, Stream[int, ValueError])
    assert (
        (parsed ^ maximum() > run)
        == (rows >> pipe >> parse ^ maximum() > run)
        == Ok(7)
    )
    assert (rows >> parse_step ^ maximum() > run) == Ok(7)
    empty = FrozenList[str]()
    assert (empty >> parse ^ maximum() > run) == Err(Empty())
    failed = FrozenList(("bad",)) >> parse ^ collect() > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)


def test_ordered_set_mapping_and_views_start_from_their_items() -> None:
    labels = FrozenOrderedSet(("abc", "d"))
    assert (labels >> len ^ collect() > run) == Ok(FrozenList((3, 1)))
    counts = FrozenOrderedDict.of({"abc": -8, "d": -4})
    assert (counts >> len ^ collect() > run) == Ok(FrozenList((3, 1)))
    assert (counts.keys() >> len ^ collect() > run) == Ok(FrozenList((3, 1)))
    assert (counts.values() >> abs ^ collect() > run) == Ok(FrozenList((8, 4)))
    pairs = FrozenList(counts.items())
    assert (pairs >> len ^ collect() > run) == Ok(FrozenList((2, 2)))


def test_collection_effect_steps_run_lazily(tmp_path: Path) -> None:
    path = tmp_path / "input"
    plan = FrozenList((path,)) >> read(bytes) ^ collect()
    _ = assert_type(plan, Effect[FrozenList[bytes], OSError])
    _ = path.write_bytes(b"ready")
    assert (plan > run) == Ok(FrozenList((b"ready",)))


def test_collection_step_keeps_required_services() -> None:
    keys = FrozenList(("DATA_PATH",))
    config = keys >> variable ^ collect()
    _ = assert_type(config, Effect[FrozenList[str], Unset, Environment])
    assert run(config, environment={"DATA_PATH": "root"}) == Ok(
        FrozenList(("root",))
    )


def test_results_load_the_effect_runtime_on_first_shift() -> None:
    script = (
        "import sys\n"
        "from std.result import Ok\n"
        "cached = Ok('1')\n"
        "assert 'std.effect' not in sys.modules\n"
        "plan = cached >> int\n"
        "assert 'std.stream' not in sys.modules\n"
        "from std.effect import Effect\n"
        "assert isinstance(plan, Effect)\n"
    )
    assert (
        (
            executed((executable, "-c", script), stdout=INHERIT, stderr=INHERIT)
            >> status_of
        )
        > run
    ) == Ok(0)


def test_collections_load_the_stream_runtime_on_first_shift() -> None:
    script = (
        "import sys\n"
        "from std.collections import FrozenList\n"
        "rows = FrozenList(('1',))\n"
        "assert 'std.stream' not in sys.modules\n"
        "assert 'std.effect' not in sys.modules\n"
        "plan = rows >> int\n"
        "from std.stream import Pipeline, Stream\n"
        "assert isinstance(plan, Stream)\n"
    )
    assert (
        (
            executed((executable, "-c", script), stdout=INHERIT, stderr=INHERIT)
            >> status_of
        )
        > run
    ) == Ok(0)


def test_regrouping_a_writer_keeps_its_input_and_destination(
    tmp_path: Path,
) -> None:
    target = tmp_path / "digits"
    save = write(bytes, mode="replace")
    encoded = encoded_digit >> save
    _ = assert_type(encoded, PipelineWriter[int, Path, OSError])
    source = Ok(7)
    inline = source >> encoded_digit >> save >> target
    named = source >> encoded >> target
    bound = source >> (encoded_digit >> (save >> target))
    _ = assert_type(inline, Effect[None, OSError])
    _ = assert_type(named, Effect[None, OSError])
    _ = assert_type(bound, Effect[None, OSError])
    for work in (inline, named, bound):
        assert not target.exists()
        assert (work > run) == Ok(None)
        assert target.read_bytes() == b"7"
        target.unlink()
