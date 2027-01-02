from sys import executable
from typing import Final

from std.command import (
    Argv,
    CommandFailed,
    Finished,
    checked,
    executed,
)
from std.result import Err, Ok
from std.runtime import run
from std.stream import step

REFUSED: Final = 3


@step
def answer(finished: Finished) -> int:
    return int(finished.stdout)


def test_a_command_runs_and_its_output_flows_on() -> None:
    product = (Argv.of(executable, "-c", "print(6 * 7)") >> executed) >> checked
    assert (product >> answer > run) == Ok(42)
    failing = (
        Argv.of(executable, "-c", f"raise SystemExit({REFUSED})") >> executed
    )
    status = failing > run
    assert isinstance(status, Ok)
    assert status.value.status == REFUSED
    refused = failing >> checked > run
    assert isinstance(refused, Err)
    assert isinstance(refused.error, CommandFailed)
