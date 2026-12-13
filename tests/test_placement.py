from collections.abc import Mapping
from pathlib import Path
from sys import executable
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.command import command
from std.decode import decoded_json
from std.result import Defect, Err, Ok
from std.runtime import NestedRunError, run
from tests.moved_steps import Place, Report, moving, staying
from tests.placing import Benchmark

ROOT: Final = Path(__file__).parent.parent


def reported(scenario: str, *, temporary: Path, cores: int) -> str:
    argv = [executable, "-X", f"cpu_count={cores}", "-m", "tests.placing"]
    ran = run(
        command([*argv, scenario], cwd=ROOT, env={"TMPDIR": str(temporary)})
    )
    assert isinstance(ran, Ok)
    return ran.value.stdout


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("placing")
    text = reported("placement", temporary=temporary, cores=4)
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


def test_stream_each_moves_a_slow_step(placed: Mapping[str, str]) -> None:
    assert placed.get("stream each") == repr(Ok(FrozenList(("moved", "moved"))))


def test_no_worker_outlives_run(placed: Mapping[str, str]) -> None:
    assert placed.get("worker gone") == "True"


def test_a_core_limit_of_one_runs_every_step_in_place(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("core limit 1") == repr(Ok(Ok("in place")))


@pytest.mark.slow
def test_each_over_eight_inputs_runs_four_times_faster_than_on_one_core(
    tmp_path: Path,
) -> None:
    text = reported("benchmark", temporary=tmp_path, cores=8)
    match decoded_json(text, Benchmark):
        case Ok({"equal": equal, "speedup": speedup}):
            assert equal
            assert speedup >= 4
        case _:
            pytest.fail(text)
