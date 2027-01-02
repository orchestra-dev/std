from io import StringIO
from pathlib import Path

from std.effect import Tracer
from std.files import File, text
from std.result import Err
from std.runtime import TestClock, run
from std.telemetry import printed


def test_a_traced_step_reports_its_name_time_and_ending() -> None:
    report = StringIO()
    reading = (File(Path("absent.txt")) >> text).traced("notes")
    found = Tracer.provides(printed(report)).provide(reading) > run(
        clock=TestClock()
    )
    assert isinstance(found, Err)
    name, _, ending = report.getvalue().split(" ", 2)
    assert (name, ending) == ("notes", "failed (FileNotFoundError)\n")
