from collections.abc import Mapping
from pathlib import Path
from sys import executable
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.command import command
from std.decode import decoded_json
from std.effect import TimedOut
from std.result import Defect, Err, Ok
from std.runtime import NestedRunError, run
from tests.moved_steps import WORK, Cancelling, Place, Report, moving, staying

ROOT: Final = Path(__file__).parent.parent


def reported(*, temporary: Path, cores: int) -> str:
    argv = [executable, "-X", f"cpu_count={cores}", "-m", "tests.placing"]
    ran = run(command(argv, cwd=ROOT, env={"TMPDIR": str(temporary)}))
    assert isinstance(ran, Ok)
    return ran.value.stdout


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("placing")
    text = reported(temporary=temporary, cores=4)
    decoded = decoded_json(text, FrozenOrderedDict[str, str])
    assert isinstance(decoded, Ok)
    return decoded.value


def report(where: Place) -> Report:
    return Report(
        where=where,
        items=FrozenList((1, 2)),
        table=FrozenOrderedDict((("b", 1), ("a", 2))),
    )


@pytest.mark.parametrize("name", moving().keys())
def test_a_slow_step_that_returns_a_result_or_a_plain_value_moves(
    name: str, placed: Mapping[str, str]
) -> None:
    assert placed.get(name) == repr(Ok("moved"))


@pytest.mark.parametrize("name", staying().keys())
def test_a_step_that_may_run_work_or_is_fast_stays_in_place(
    name: str, placed: Mapping[str, str]
) -> None:
    assert placed.get(name) == repr(Ok("in place"))


def test_a_slow_step_defined_in_the_main_module_moves(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("defined in the main module") == repr(Ok("moved"))


def test_ok_and_err_records_come_back_equal_from_a_moved_step(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("ok record") == repr(Ok(report(Place.MOVED)))
    assert placed.get("err record") == repr(Err(report(Place.MOVED)))


def test_an_exception_raised_in_a_moved_step_comes_back_as_a_defect(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("raised") == repr(Defect(exception=ValueError("moved")))


def test_run_inside_a_moved_step_ends_as_a_defect(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("nested run") == repr(Defect(exception=NestedRunError()))


@pytest.mark.parametrize(
    "name",
    [
        "value that can't cross",
        "result that can't cross",
        "module that can't import",
    ],
)
def test_a_step_whose_value_result_or_module_cannot_cross_runs_in_place(
    name: str, placed: Mapping[str, str]
) -> None:
    assert placed.get(name) == repr(Ok("in place"))


def test_a_step_whose_first_value_cannot_cross_moves_for_the_next_value(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("value that crosses after one that can't") == repr(
        Ok("moved")
    )


def test_stream_each_moves_a_slow_step(placed: Mapping[str, str]) -> None:
    assert placed.get("stream each") == repr(Ok(FrozenList(("moved", "moved"))))


def test_each_moves_the_calls_after_the_first_slow_one(
    placed: Mapping[str, str],
) -> None:
    worked = sum(number * number for number in range(WORK))
    assert placed.get("each over slow inputs") == repr(
        Ok(
            FrozenList((
                ("in place", worked),
                *(("moved", worked) for _ in range(3)),
            ))
        )
    )


def test_no_worker_outlives_run(placed: Mapping[str, str]) -> None:
    assert placed.get("worker gone") == "True"


def test_a_core_limit_of_one_runs_every_step_in_place(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("core limit 1") == repr(Ok(Ok("in place")))


def test_a_moved_step_counts_as_running_work_under_test_clock(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("limited under TestClock") == repr(Ok(Ok("moved")))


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
    assert (
        found.ended,
        found.prompt,
        found.killed,
        found.following,
        found.replaced,
    ) == (repr(ended), True, killed, FrozenList(("moved",) * 3), True)
