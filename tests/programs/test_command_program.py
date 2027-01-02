from sys import executable
from typing import Final

from std.command import CommandFailed, Finished, checked, executed
from std.result import Err, Ok
from std.runtime import run
from std.stream import step

REFUSED: Final = 3


@step
def answer(finished: Finished) -> int:
    return int(finished.stdout)


def test_a_command_runs_and_its_output_flows_on() -> None:
    product = executed((executable, "-c", "print(6 * 7)")) >> checked
    assert (product >> answer > run) == Ok(42)
    failing = executed((executable, "-c", f"raise SystemExit({REFUSED})"))
    status = failing > run
    assert isinstance(status, Ok)
    assert status.value.status == REFUSED
    refused = failing >> checked > run
    assert isinstance(refused, Err)
    assert isinstance(refused.error, CommandFailed)
