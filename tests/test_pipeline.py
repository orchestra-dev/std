from importlib.resources import files
from pathlib import Path
from sys import executable
from typing import Final, assert_type, final

from nodejs_wheel.executable import call_node

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.command import command_status
from std.consumers import Empty, collect, maximum
from std.effect import Effect, Environment, Unset, settled, variable
from std.files import read_bytes, temp_directory, write_bytes
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import Stream, file_lines, pipe, step, streamed
from tests.test_collections import TESTS, TYPE_CHECK_BUDGET_SECONDS
from tests.test_consumers import parse

parse_step: Final = step(parse)


def test_operator_aware_start() -> None:
    rows = ("4", "7")
    assert parse_step("7") == Ok(7)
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
    plan = path >> read_bytes
    _ = assert_type(plan, Effect[bytes, OSError])
    assert isinstance(plan > run, Err)
    _ = path.write_bytes(b"first")
    assert (plan > run) == Ok(b"first")
    _ = path.write_bytes(b"second")
    assert (path >> read_bytes > run) == Ok(b"second")
    assert (path >> pipe >> read_bytes > run) == Ok(b"second")
    assert (plan > run) == Ok(b"second")
    assert (b"data" >> pipe >> len > run) == Ok(4)


def test_write_bytes_accepts_raw_and_upstream_bytes(tmp_path: Path) -> None:
    source = tmp_path / "source"
    snapshot = tmp_path / "snapshot"
    publish = write_bytes(snapshot, mode="replace")
    copy = source >> read_bytes >> publish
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


@final
@record
class Label:
    text: str


def label_size(label: Label) -> int:
    return len(label.text)


def test_records_and_existing_sources() -> None:
    label = Label(text="ready")
    assert (label >> pipe >> label_size > run) == Ok(5)
    measure = step(label_size)
    assert (label >> measure > run) == Ok(5)
    source = streamed((1, 2))
    assert (source >> pipe) is source
    work = settled(Ok(2))
    assert (work >> pipe) is work
    assert (Ok("7") >> pipe >> parse > run) == Ok(7)
    assert (Err("stop") >> pipe > run) == Err("stop")


def test_existing_stream(tmp_path: Path) -> None:
    source = tmp_path / "numbers"
    _ = source.write_text("4\n7\n")
    result = file_lines(source) >> pipe >> parse ^ maximum() > run
    assert result == Ok(7)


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


def test_type_checker_rejects_invalid_pipelines(tmp_path: Path) -> None:
    fixture = TESTS / "fixtures" / "invalid_pipeline.txt"
    module = tmp_path / "invalid_pipeline.py"
    _ = module.write_text(fixture.read_text())
    assert (command_status((executable, str(module))) > run) == Ok(0)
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
    assert checked.stdout.count('cannot be assigned to parameter "argv"') == 5
    assert checked.stdout.count('Operator ">" not supported') == 7
    assert checked.stdout.count('Operator ">>" not supported') == 8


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
    assert (counts.items() >> len ^ collect() > run) == Ok(FrozenList((2, 2)))


def test_collection_effect_steps_run_lazily(tmp_path: Path) -> None:
    path = tmp_path / "input"
    plan = FrozenList((path,)) >> read_bytes ^ collect()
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


def test_collections_load_the_stream_runtime_on_first_shift() -> None:
    script = (
        "import sys\n"
        "from std.collections import FrozenList\n"
        "rows = FrozenList(('1',))\n"
        "assert 'std.stream' not in sys.modules\n"
        "assert 'std.effect' not in sys.modules\n"
        "plan = rows >> int\n"
        "from std.stream import Stream\n"
        "assert isinstance(plan, Stream)\n"
    )
    assert (command_status((executable, "-c", script)) > run) == Ok(0)
