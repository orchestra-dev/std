from collections.abc import Mapping, Sequence
from dataclasses import FrozenInstanceError
from pathlib import Path
from shutil import copyfile, copytree, ignore_patterns
from signal import SIGKILL
from sys import executable
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.command import command
from std.decode import decoded_json
from std.effect import TimedOut
from std.result import Defect, Err, Ok
from std.runtime import NestedRunError, run
from tests.losing import Lost, Raising
from tests.lost_steps import EXIT_STATUS
from tests.moved_steps import (
    WORK,
    Cancelling,
    Place,
    Replaced,
    Report,
    moving,
    staying,
)
from tests.placing import CLOSURES, QUEUED, SLOW_WORK

ROOT: Final = Path(__file__).parent.parent
BOOTING: Final = 8
FEWER_CORES: Final = 3
LIMITED_FREE: Final = 2
CHILD_SECONDS: Final = 120


def reported(
    *, temporary: Path, cores: int, program: Sequence[str], root: Path = ROOT
) -> str:
    argv = [executable, "-X", f"cpu_count={cores}", *program]
    environment = {"TMPDIR": str(temporary), "PYTHONPATH": str(root)}
    ran = run(
        command(argv, cwd=root, env=environment).limited(seconds=CHILD_SECONDS)
    )
    assert isinstance(ran, Ok), ran
    return ran.value.stdout


@pytest.fixture(scope="module")
def lost(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("losing")
    text = reported(
        temporary=temporary,
        cores=4,
        program=("-m", "tests.losing", str(temporary)),
    )
    decoded = decoded_json(text, FrozenOrderedDict[str, str])
    assert isinstance(decoded, Ok)
    return decoded.value


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("placing")
    text = reported(
        temporary=temporary, cores=4, program=("-m", "tests.placing")
    )
    decoded = decoded_json(text, FrozenOrderedDict[str, str])
    assert isinstance(decoded, Ok)
    return decoded.value


def declaring_report(*, temporary: Path, root: Path) -> Mapping[str, str]:
    text = reported(
        temporary=temporary,
        cores=4,
        program=("-m", "tests.declaring"),
        root=root,
    )
    decoded = decoded_json(text, FrozenOrderedDict[str, str])
    assert isinstance(decoded, Ok)
    return decoded.value


@pytest.fixture(scope="module")
def declared(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    return declaring_report(
        temporary=tmp_path_factory.mktemp("declared"), root=ROOT
    )


@pytest.fixture(scope="module")
def deferred(tmp_path_factory: pytest.TempPathFactory) -> Mapping[str, str]:
    temporary = tmp_path_factory.mktemp("deferred")
    tests = copytree(
        ROOT / "tests",
        temporary / "tests",
        ignore=ignore_patterns("__pycache__"),
    )
    steps = tests / "declared_steps.py"
    source = steps.read_text(encoding="utf-8")
    _ = steps.write_text(
        f"from __future__ import annotations\n{source}", encoding="utf-8"
    )
    return declaring_report(temporary=temporary, root=temporary)


@pytest.mark.parametrize(
    "name",
    [
        "plain",
        "result",
        "union",
        "alias",
        "wrapped",
        "bound method",
        "unresolved parameter",
    ],
)
def test_a_step_moves_whether_its_return_is_written_plainly_or_deferred(
    name: str, declared: Mapping[str, str], deferred: Mapping[str, str]
) -> None:
    assert (declared.get(name), deferred.get(name)) == ("Ok(True)",) * 2


@pytest.mark.parametrize(
    "name",
    [
        "effect",
        "result or effect",
        "unresolved return",
        "return that raises while resolving",
    ],
)
def test_a_step_stays_whether_its_return_is_written_plainly_or_deferred(
    name: str, declared: Mapping[str, str], deferred: Mapping[str, str]
) -> None:
    assert (declared.get(name), deferred.get(name)) == ("Ok(False)",) * 2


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
    [*staying(0).keys(), "value that can't cross", "module that can't import"],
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


def test_stream_mapping_moves_a_slow_step(placed: Mapping[str, str]) -> None:
    assert placed.get("stream mapping") == repr(
        Ok(FrozenList((Place.MOVED,) * 2))
    )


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


@pytest.mark.parametrize("cores", [BOOTING, FEWER_CORES])
def test_each_moves_every_call_after_the_first_when_the_boot_is_quicker(
    cores: int, tmp_path: Path
) -> None:
    script = tmp_path / "booting.py"
    _ = copyfile(ROOT / "tests" / "booting.py", script)
    text = reported(temporary=tmp_path, cores=cores, program=(str(script),))
    moved = (Place.MOVED,) * (BOOTING - 1)
    assert text == repr(Ok(FrozenList((Place.IN_PLACE, *moved))))


@pytest.mark.parametrize(
    "name", ["bytes held for closures", "bytes held for wrapped closures"]
)
def test_closures_of_one_function_share_one_placement_fact(
    name: str, placed: Mapping[str, str]
) -> None:
    assert int(placed.get(name, "")) < CLOSURES


def test_a_call_waiting_long_for_a_busy_worker_moves_when_it_frees(
    placed: Mapping[str, str],
) -> None:
    queued = (Place.IN_PLACE, *(Place.MOVED,) * (QUEUED - 1))
    assert placed.get("waited for a busy worker") == repr(
        Ok(FrozenList(queued))
    )


def test_a_cancel_during_the_pool_start_releases_the_cores_it_took(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("after a cancelled start") == repr(
        Ok((Place.MOVED, LIMITED_FREE))
    )


def test_a_step_fast_in_one_run_is_sampled_again_in_the_next(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("slow after a fast run") == repr(
        Ok(FrozenList((Place.IN_PLACE, Place.MOVED, Place.MOVED)))
    )


def test_a_step_that_cannot_cross_stops_waiting_for_a_worker(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("unpicklable beside a busy worker") == repr(
        Ok(Place.IN_PLACE)
    )


def test_a_worker_cancelled_as_the_run_ends_is_not_replaced(
    placed: Mapping[str, str],
) -> None:
    assert placed.get("spawned for a run ended by a cancel") == "1"


def test_a_call_waiting_for_a_worker_counts_as_running_work_under_test_clock(
    placed: Mapping[str, str],
) -> None:
    worked = sum(number * number for number in range(SLOW_WORK))
    assert (
        placed.get("slow step under TestClock"),
        placed.get("slow step under TestClock in place"),
    ) == (repr(Ok(Ok(worked))), repr(Ok(Ok(worked))))


def lost_in(step: str, *, loss: str, status: int) -> str:
    return (
        "Defect(exception=MovedStepError("
        f"step='tests.lost_steps.{step}', loss=<Loss.{loss.upper()}: '{loss}'>,"
        f" status={status}))"
    )


IN_PLACE_ONLY: Final = FrozenList(((0, Place.IN_PLACE),))
RAN_IN_A_WORKER: Final = FrozenList(((0, Place.IN_PLACE), (1, Place.MOVED)))


@pytest.mark.parametrize(
    ("name", "ended", "journal"),
    [
        (
            "refused_here",
            "Ok(1)",
            FrozenList(((0, Place.IN_PLACE), (1, Place.IN_PLACE))),
        ),
        (
            "sent_partly",
            lost_in("sent_partly", loss="partial_send", status=-SIGKILL),
            IN_PLACE_ONLY,
        ),
        (
            "exiting_before",
            lost_in("exiting_before", loss="no_reply", status=EXIT_STATUS),
            IN_PLACE_ONLY,
        ),
        (
            "exiting_after",
            lost_in("exiting_after", loss="no_reply", status=EXIT_STATUS),
            RAN_IN_A_WORKER,
        ),
        (
            "unencodable",
            lost_in("unencodable", loss="unencodable_result", status=-SIGKILL),
            RAN_IN_A_WORKER,
        ),
        (
            "malformed",
            lost_in("malformed", loss="malformed_reply", status=-SIGKILL),
            RAN_IN_A_WORKER,
        ),
        (
            "raised_unpicklable",
            lost_in(
                "raised_unpicklable", loss="unencodable_result", status=-SIGKILL
            ),
            RAN_IN_A_WORKER,
        ),
        ("cancelled", "Ok(-1)", RAN_IN_A_WORKER),
    ],
)
def test_a_moved_call_runs_in_place_only_after_the_worker_refuses_it(
    name: str,
    ended: str,
    journal: Sequence[tuple[int, Place]],
    lost: Mapping[str, str],
) -> None:
    decoded = decoded_json(lost.get(name, ""), Lost)
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (found.ended, found.journal, found.later) == (
        ended,
        journal,
        Place.MOVED,
    )


def test_a_worker_lost_during_each_ends_the_run_with_its_exit_status(
    lost: Mapping[str, str],
) -> None:
    ended = lost_in("exiting_after", loss="no_reply", status=EXIT_STATUS)
    assert lost.get("each") == f"(Ok({ended}), True)"


@pytest.mark.parametrize(
    ("step", "raised"),
    [
        ("refusing", repr(("refusing refused with 1", "refusing", 1))),
        (
            "missing",
            repr(("FileNotFoundError", "[Errno 2] missing: 'missing'")),
        ),
    ],
)
def test_a_moved_step_ends_in_the_exception_it_raises_as_in_place(
    step: str, raised: str, lost: Mapping[str, str]
) -> None:
    decoded = decoded_json(lost.get(f"raising {step}", ""), Raising)
    assert isinstance(decoded, Ok)
    found = decoded.value
    assert (
        found.raised,
        lost.get(f"raising {step} in place"),
        found.journal,
        found.workers_kept,
        found.later,
    ) == (raised, raised, RAN_IN_A_WORKER, True, Place.MOVED)
