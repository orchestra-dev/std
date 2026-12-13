from os import getpid, mkfifo
from pathlib import Path
from sys import argv, stdout

from std.effect import each, settled
from std.result import Ok
from std.runtime import TestClock, run
from tests.moved_steps import where_as_result


def hanging_report(script: Path) -> str:
    script.unlink()
    mkfifo(script)
    flow = settled(Ok((getpid(),) * 4)) >> each(where_as_result)
    return repr((run(flow), run(flow, clock=TestClock())))


if __name__ == "__main__":
    script, *_ = argv
    _ = stdout.write(hanging_report(Path(script)))
