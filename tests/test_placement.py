from collections.abc import Callable, Mapping, Sequence
from dataclasses import FrozenInstanceError
from pathlib import Path
from shutil import copyfile
from sys import executable
from tracemalloc import Filter, start, stop, take_snapshot
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.command import command
from std.decode import decoded_json
from std.effect import TimedOut, collected, settled
from std.result import Defect, Err, Ok
from std.runtime import NestedRunError, run
from tests.moved_steps import (
    WORK,
    Cancelling,
    Place,
    Replaced,
    Report,
    moving,
    staying,
)

ROOT: Final = Path(__file__).parent.parent
PLACEMENT: Final = "*/std/_placement.py"
CLOSURES: Final = 10_000


def reported(*, temporary: Path, cores: int, program: Sequence[str]) -> str:
    argv = [executable, "-X", f"cpu_count={cores}", *program]
    environment = {"TMPDIR": str(temporary), "PYTHONPATH": str(ROOT)}
    ran = run(command(argv, cwd=ROOT, env=environment))
    assert isinstance(ran, Ok)
    return ran.value.stdout


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("placing")
    text = reported(
        temporary=temporary, cores=4, program=("-m", "tests.placing")
    )
    decoded = decoded_json(text, FrozenOrderedDict[str, str])
    assert isinstance(decoded, Ok)
    return decoded.value


def report(where: Place) -> Report:
    return Report(
        where=where,
        items=FrozenList((1, 2)),
        table=FrozenOrderedDict((("b", 1), ("a", 2))),
    )


@pytest.mark.parametrize(
    "name", [*moving(0).keys(), "defined in the main module"]
)
def test_a_slow_step_that_returns_a_result_or_a_plain_value_moves(
    name: str, placed: Mapping[str, str]
) -> None:
    assert placed.get(name) == repr(Ok(Place.MOVED))


@pytest.mark.parametrize(
    "name",
    [
        *staying(0, large=ROOT).keys(),
        "value that can't cross",
        "result that can't cross",
        "module that can't import",
    ],
)
def test_a_step_that_may_not_move_or_cannot_cross_stays_in_place(
    name: str, placed: Mapping[str, str]
) -> None:
    assert placed.get(name) == repr(Ok(Place.IN_PLACE))


def test_an_unannotated_step_stays_in_place(placed: Mapping[str, str]) -> None:
    refused = FrozenInstanceError(f"cannot delete field {placed.get('main')}")
    assert placed.get("unannotated") == repr(Defect(exception=refused))


def test_a_step_whose_recent_samples_include_a_fast_one_stays_in_place(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("one slow sample before fast ones") == repr(
        Ok((Place.IN_PLACE,) * 2)
    )


def test_ok_and_err_records_come_back_equal_from_a_moved_step(
    placed: Mapping[str, str],
) -> None:
    assert (placed.get("ok record"), placed.get("err record")) == (
        repr(Ok(report(Place.MOVED))),
        repr(Err(report(Place.MOVED))),
    )


def test_an_exception_raised_in_a_moved_step_comes_back_as_a_defect(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("raised") == repr(
        Defect(exception=ValueError(Place.MOVED))
    )


def test_run_inside_a_moved_step_ends_as_a_defect(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("nested run") == repr(Defect(exception=NestedRunError()))


def test_a_step_whose_first_value_cannot_cross_moves_for_the_next_value(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("value that crosses after one that can't") == repr(
        Ok(Place.MOVED)
    )


def test_stream_each_moves_a_slow_step(placed: Mapping[str, str]) -> None:
    assert placed.get("stream each") == repr(Ok(FrozenList((Place.MOVED,) * 2)))


def test_each_runs_a_fresh_step_in_place_first_and_gives_equal_results(
    placed: Mapping[str, str],
) -> None:
    worked = sum(number * number for number in range(WORK))
    found = placed.get("each over slow inputs", "")
    assert found.startswith(f"Ok(FrozenList((({Place.IN_PLACE!r}, {worked}), ")
    assert found.count(f", {worked})") == 4


def test_no_worker_outlives_run(placed: Mapping[str, str]) -> None:
    assert placed.get("worker gone") == "True"


def test_a_core_limit_of_one_runs_every_step_in_place(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("core limit 1") == repr(Ok(Ok(Place.IN_PLACE)))


def test_a_moved_step_counts_as_running_work_under_test_clock(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("limited under TestClock") == repr(Ok(Ok(Place.MOVED)))


@pytest.mark.parametrize(
    ("name", "ended", "killed"),
    [
        ("limited on a moved step", Err(TimedOut(seconds=0.05)), 1),
        ("failing sibling in collected", Err("failed"), 2),
        ("lost race", Ok(-1), 1),
    ],
)
def test_cancelling_a_moved_step_kills_its_worker_and_the_next_step_moves(
    name: str, ended: object, killed: int, placed: Mapping[str, str]
) -> None:
    decoded = decoded_json(placed.get(name, ""), Cancelling)
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (found.ended, found.killed, found.following, found.replaced) == (
        repr(ended),
        killed,
        FrozenList((Place.MOVED,) * 3),
        True,
    )


def test_a_worker_killed_while_idle_is_replaced_and_later_calls_move(
    placed: Mapping[str, str],
) -> None:
    decoded = decoded_json(placed.get("killed idle worker", ""), Replaced)
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (found.following, found.later, found.killed_gone) == (
        Place.IN_PLACE,
        Place.MOVED,
        True,
    )


def test_a_pool_under_a_core_limit_holds_that_many_slots_with_its_own(
    placed: Mapping[str, str],
) -> None:
    assert (
        placed.get("slots left beside core limit 2"),
        placed.get("slots left beside the default"),
    ) == (repr(Ok(2)), repr(Ok(0)))


def test_a_worker_that_never_starts_leaves_every_call_in_place(
    tmp_path: Path,
) -> None:
    script = tmp_path / "hanging.py"
    _ = copyfile(ROOT / "tests" / "hanging.py", script)
    text = reported(temporary=tmp_path, cores=4, program=(str(script),))
    in_place = Ok(FrozenList((Place.IN_PLACE,) * 4))
    assert text == repr((in_place, in_place))


def test_a_call_that_waited_out_a_slow_boot_leaves_later_calls_to_move(
    tmp_path: Path,
) -> None:
    script = tmp_path / "booting.py"
    _ = copyfile(ROOT / "tests" / "booting.py", script)
    text = reported(temporary=tmp_path, cores=2, program=(str(script),))
    in_place = repr(Place.IN_PLACE)
    assert text.startswith(f"Ok(FrozenList(({in_place}, {in_place}, ")
    assert repr(Place.MOVED) in text


def adding(number: int) -> Callable[[int], int]:
    def added(given: int) -> int:
        return given + number

    return added


def test_closures_of_one_function_share_one_placement_fact() -> None:
    flows = FrozenList(
        settled(Ok(number)) >> adding(number) for number in range(CLOSURES)
    )
    start()
    try:
        found = run(collected(flows, at_once=1))
        held = take_snapshot().filter_traces((
            Filter(inclusive=True, filename_pattern=PLACEMENT),
        ))
    finally:
        stop()
    assert found == Ok(tuple(number * 2 for number in range(CLOSURES)))
    assert sum(trace.size for trace in held.traces) < CLOSURES
