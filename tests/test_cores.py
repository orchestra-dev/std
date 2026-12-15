from errno import EEXIST, EISDIR
from os import getuid, strerror
from pathlib import Path
from sys import executable
from typing import Final

import pytest

from std.collections import FrozenList
from std.command import command
from std.effect import TimedOut
from std.result import Defect, Ok
from std.runtime import reserved_cores, run
from tests.reserving import AllHeld

ROOT: Final = Path(__file__).parent.parent


def reported(scenario: str, *, temporary: Path) -> str:
    argv = [executable, "-X", "cpu_count=16", "-m", "tests.reserving"]
    ran = run(
        command([*argv, scenario], cwd=ROOT, env={"TMPDIR": str(temporary)})
    )
    assert isinstance(ran, Ok)
    return ran.value.stdout


def test_two_leases_of_twelve_on_sixteen_slots_get_twelve_and_four(
    tmp_path: Path,
) -> None:
    assert reported("two-leases", temporary=tmp_path) == repr(Ok((12, 4)))


def test_slots_come_back_after_failure_and_cancellation(tmp_path: Path) -> None:
    found = reported("after-failure-and-cancel", temporary=tmp_path)
    assert found == repr(Ok(16))


def test_with_every_slot_held_the_program_still_completes(
    tmp_path: Path,
) -> None:
    squares = FrozenList((0, 1, 4, 9))
    expected = Ok(AllHeld(held=16, left=0, squares=squares))
    assert reported("all-held", temporary=tmp_path) == repr(expected)


def test_a_waiting_reservation_takes_a_free_slot_even_if_the_first_is_held(
    tmp_path: Path,
) -> None:
    assert reported("any-slot", temporary=tmp_path) == repr(Ok((None, 1)))


def test_a_cancelled_waiter_leaves_the_slots_available(tmp_path: Path) -> None:
    assert reported("cancelled-waiter", temporary=tmp_path) == repr(
        Ok((TimedOut(seconds=0.2), 16))
    )


@pytest.mark.parametrize("at_most", [0, -1])
def test_reserved_cores_refuses_a_bound_below_one(at_most: int) -> None:
    with pytest.raises(ValueError, match=rf"^{at_most}$"):
        _ = reserved_cores(at_most=at_most)


@pytest.mark.parametrize("number", [EEXIST, EISDIR])
def test_core_reservations_surface_filesystem_errors(
    tmp_path: Path, number: int
) -> None:
    slots = tmp_path / f"std-cores-{getuid()}"
    if number == EISDIR:
        (slots / "0").mkdir(parents=True)
    else:
        slots.touch()

    expected = Ok(Defect(exception=OSError(number, strerror(number))))
    assert reported("reservation-defect", temporary=tmp_path) == repr(expected)
