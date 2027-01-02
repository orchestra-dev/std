from collections.abc import Mapping, Sequence
from errno import ENOENT
from pathlib import Path
from shutil import copytree, ignore_patterns
from sys import executable
from typing import Final

import pytest

from std.codec import Json, decode
from std.collections import FrozenList, FrozenOrderedDict
from std.command import (
    Argv,
    checked,
    executed,
)
from std.result import Defect, Err, Ok
from std.runtime import NestedRunError, run
from tests.losing import GeneratedReport, Lost, MissingModuleRecovery, Raising
from tests.moved_steps import WORK, Place, Replaced, Report
from tests.placing import QUEUED, SLOW_WORK

ROOT: Final = Path(__file__).parent.parent
LIMITED_FREE: Final = 2
CHILD_SECONDS: Final = 120


def reported(
    *,
    temporary: Path,
    cores: int,
    program: Sequence[str],
    root: Path = ROOT,
) -> str:
    argv = [executable, "-X", f"cpu_count={cores}", *program]
    environment = {
        "TMPDIR": str(temporary),
        "HOME": str(temporary),
        "PYTHONPATH": str(root),
    }
    ran = (
        Argv.of(*argv) >> executed(cwd=root, env=environment) >> checked
    ).limited(seconds=CHILD_SECONDS) > run
    assert isinstance(ran, Ok), ran
    return ran.value.stdout


def worker_report(
    factory: pytest.TempPathFactory,
    *,
    group: str,
) -> Mapping[str, str]:
    temporary = factory.mktemp(group)
    _ = copytree(
        ROOT / "tests",
        temporary / "tests",
        ignore=ignore_patterns("__pycache__"),
    )
    text = reported(
        temporary=temporary,
        cores=4,
        program=("-m", "tests.losing", group, str(temporary)),
        root=temporary,
    )
    decoded = text >> decode(Json(FrozenOrderedDict[str, str])) > run
    assert isinstance(decoded, Ok)
    return decoded.value


@pytest.fixture(scope="module")
def lost(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    return worker_report(tmp_path_factory, group="losing")


@pytest.fixture(scope="module")
def raised_reports(
    tmp_path_factory: pytest.TempPathFactory,
) -> Mapping[str, str]:
    return worker_report(tmp_path_factory, group="raising")


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("placing")
    text = reported(
        temporary=temporary, cores=4, program=("-m", "tests.placing")
    )
    decoded = text >> decode(Json(FrozenOrderedDict[str, str])) > run
    assert isinstance(decoded, Ok)
    return decoded.value


def report(where: Place) -> Report:
    return Report(
        where=where,
        items=FrozenList(1, 2),
        table=FrozenOrderedDict(("b", 1), ("a", 2)),
    )


@pytest.mark.parametrize(
    "name", ["returns a plain value", "defined in the main module"]
)
def test_a_slow_step_crosses_to_a_worker(
    name: str,
    placed: Mapping[str, str],
) -> None:
    assert placed.get(name) == repr(Ok(Place.MOVED))


def test_a_value_that_cannot_cross_stays_in_place(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("value that can't cross") == repr(Ok(Place.IN_PLACE))


@pytest.mark.parametrize(
    ("mode", "where"),
    [
        ("control", Place.MOVED),
        ("profile", Place.IN_PLACE),
        ("trace", Place.IN_PLACE),
        ("monitoring", Place.IN_PLACE),
    ],
)
def test_observation_keeps_an_eligible_step_in_the_caller(
    mode: str,
    where: Place,
    tmp_path: Path,
) -> None:
    found = reported(
        temporary=tmp_path, cores=4, program=("-m", "tests.placing", mode)
    )
    expected = Ok(Ok(where))
    assert found == repr(expected)


def test_ok_and_err_records_come_back_equal_from_a_moved_step(
    placed: Mapping[str, str],
) -> None:
    moved = report(Place.MOVED)
    assert (placed.get("ok record"), placed.get("err record")) == (
        repr(Ok(moved)),
        repr(Err(moved)),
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


def test_stream_mapping_moves_a_slow_step(placed: Mapping[str, str]) -> None:
    both = FrozenList.of((Place.MOVED,) * 2)
    assert placed.get("stream mapping") == repr(Ok(both))


def test_each_can_move_work_and_preserves_results(
    placed: Mapping[str, str],
) -> None:
    worked = sum(number * number for number in range(WORK))
    found = placed.get("each over slow inputs", "")
    assert repr(Place.MOVED) in found
    assert found.count(f", {worked})") == 4


def test_no_worker_outlives_run(placed: Mapping[str, str]) -> None:
    assert placed.get("worker gone") == "True"


def test_a_core_limit_of_one_runs_every_step_in_place(
    placed: Mapping[str, str],
) -> None:
    expected = Ok(Ok(Place.IN_PLACE))
    assert placed.get("core limit 1") == repr(expected)


def test_a_moved_step_counts_as_running_work_under_test_clock(
    placed: Mapping[str, str],
) -> None:
    expected = Ok(Ok(Place.MOVED))
    assert placed.get("limited under TestClock") == repr(expected)


def test_a_worker_killed_while_idle_is_replaced_and_later_calls_move(
    placed: Mapping[str, str],
) -> None:
    decoded = (
        placed.get("killed idle worker", "") >> decode(Json(Replaced)) > run
    )
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert found.later is Place.MOVED
    assert found.killed == "gone"


def test_a_pool_under_a_core_limit_holds_that_many_slots_with_its_own(
    placed: Mapping[str, str],
) -> None:
    assert (
        placed.get("slots left beside core limit 2"),
        placed.get("slots left beside the default"),
    ) == (repr(Ok(2)), repr(Ok(0)))


def test_a_call_waiting_long_for_a_busy_worker_moves_when_it_frees(
    placed: Mapping[str, str],
) -> None:
    queued = (Place.IN_PLACE, *(Place.MOVED,) * (QUEUED - 1))
    waited = FrozenList.of(queued)
    assert placed.get("waited for a busy worker") == repr(Ok(waited))


def test_one_cancelled_consumer_does_not_lose_the_shared_core_grant(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("after a cancelled start") == repr(
        Ok((Place.MOVED, LIMITED_FREE))
    )


def test_a_step_that_cannot_cross_stops_waiting_for_a_worker(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("unpicklable beside a busy worker") == repr(
        Ok(Place.IN_PLACE)
    )


def test_a_call_waiting_for_a_worker_counts_as_running_work_under_test_clock(
    placed: Mapping[str, str],
) -> None:
    worked = sum(number * number for number in range(SLOW_WORK))
    finished = Ok(Ok(worked))
    expected = repr(finished)
    assert (
        placed.get("slow step under TestClock"),
        placed.get("slow step under TestClock in place"),
    ) == (expected, expected)


def lost_in(step: str) -> str:
    return f"Defect(exception=MovedStepError(step='tests.lost_steps.{step}'))"


IN_PLACE_ONLY: Final = FrozenList((0, Place.IN_PLACE))
RAN_IN_A_WORKER: Final = FrozenList((0, Place.IN_PLACE), (1, Place.MOVED))


@pytest.mark.parametrize(
    ("name", "ended", "journal"),
    [
        ("exiting_before", lost_in("exiting_before"), IN_PLACE_ONLY),
        ("exiting_after", lost_in("exiting_after"), RAN_IN_A_WORKER),
        ("unencodable", lost_in("unencodable"), RAN_IN_A_WORKER),
        ("malformed", lost_in("malformed"), RAN_IN_A_WORKER),
        ("cancelled", "Ok(-1)", RAN_IN_A_WORKER),
    ],
)
def test_a_dispatched_call_is_never_replayed(
    name: str,
    ended: str,
    journal: Sequence[tuple[int, Place]],
    lost: Mapping[str, str],
) -> None:
    decoded = lost.get(name, "") >> decode(Json(Lost)) > run
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (found.ended, found.journal, found.later) == (
        ended,
        journal,
        Place.MOVED,
    )


def test_cancelling_a_dispatched_step_reaps_the_worker(
    lost: Mapping[str, str],
) -> None:
    assert lost.get("cancelled worker reaped") == "True"


def test_a_worker_lost_during_each_never_replays_its_call(
    lost: Mapping[str, str],
) -> None:
    ended = lost_in("exiting_after")
    assert lost.get("each") == f"(Ok({ended}), True)"


@pytest.mark.parametrize(
    ("step", "raised"),
    [
        ("missing", repr((ENOENT, "missing", "missing", "1"))),
        ("declared", repr(("declared", 1))),
    ],
)
def test_a_moved_step_ends_in_the_exception_it_raises_as_in_place(
    step: str,
    raised: str,
    raised_reports: Mapping[str, str],
) -> None:
    decoded = (
        raised_reports.get(f"raising {step}", "") >> decode(Json(Raising)) > run
    )
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (
        found.raised,
        raised_reports.get(f"raising {step} in place"),
        found.journal,
        found.worker,
        found.later,
    ) == (raised, raised, RAN_IN_A_WORKER, "kept", Place.MOVED)


def test_a_missing_worker_module_leaves_healthy_steps_movable(
    lost: Mapping[str, str],
) -> None:
    assert lost.get("missing module") == repr(
        Ok(
            MissingModuleRecovery(
                module="tests.parent_only_steps",
                first=Place.MOVED,
                second=Place.MOVED,
            )
        )
    )


@pytest.mark.parametrize(
    ("step", "qualified_type", "message", "cause"),
    [
        (
            "refusing",
            "tests.lost_steps.RefusedError",
            "refusing refused with 1",
            None,
        ),
        ("reduced", "tests.lost_steps.ReducedError", "failure 1", None),
        (
            "unprintable",
            "tests.lost_steps.UnprintableError",
            "<message unavailable>",
            None,
        ),
        (
            "slotted_declared",
            "tests.lost_steps.SlottedDeclaredError",
            "slotted input.csv",
            None,
        ),
        (
            "mutated_missing",
            "builtins.FileNotFoundError",
            "updated: 'input.csv'",
            None,
        ),
        (
            "mutated_import",
            "builtins.ModuleNotFoundError",
            "updated import diagnostics",
            None,
        ),
        (
            "raised_unpicklable",
            "builtins.ValueError",
            "generator object",
            "FileNotFoundError: missing input",
        ),
    ],
)
def test_unsupported_worker_exceptions_keep_diagnostics_and_the_worker(
    step: str,
    qualified_type: str,
    message: str,
    cause: str | None,
    raised_reports: Mapping[str, str],
) -> None:
    decoded = (
        raised_reports.get(f"raising {step}", "") >> decode(Json(Raising)) > run
    )
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert qualified_type in found.raised
    assert message in found.raised
    assert "Traceback (most recent call last)" in found.raised
    if cause is not None:
        assert cause in found.raised
    assert (found.journal, found.worker, found.later) == (
        RAN_IN_A_WORKER,
        "kept",
        Place.MOVED,
    )


def test_generated_declared_exception_fields_match_local_and_moved_observations(
    raised_reports: Mapping[str, str],
) -> None:
    decoded = (
        raised_reports.get("generated declared fields", "")
        >> decode(Json(GeneratedReport))
        > run
    )
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert found.local == found.expected
    assert found.moved == found.expected
    assert found.local_journal == FrozenList.of(
        (number, found.main) for number in range(len(found.expected) + 1)
    )
    [worker] = frozenset(pid for number, pid in found.moved_journal if number)
    assert worker != found.main
    assert found.moved_journal == FrozenList(
        (0, found.main),
        *((number, worker) for number in range(1, len(found.expected) + 1)),
    )
