from enum import Enum
from pathlib import Path
from typing import Final, final

from std.collections import FrozenList
from std.command import Argv
from std.program import Flag, Help, Option, Positional, about, parsed
from std.record import record
from std.result import Err, Ok, raised
from std.schema import Whole


@final
class Jobs(Whole, least=1): ...


@final
class Scope(Enum):
    FULL = "full"
    STATIC = "static"


@final
@about("run the checks")
@record
class Run:
    project: Positional[Path] = Positional(text="the folder to check")
    scope: Flag[Scope] = Flag(
        on=Scope.STATIC,
        default=Scope.FULL,
        spelling="--static",
        text="run the fast checks only",
    )
    jobs: Option[Jobs | None] = Option(default=None, short="-j")
    rules: Option[FrozenList[str]] = Option(
        default=FrozenList[str](), metavar="RULE", text="repeat to add more"
    )


HELP: Final = """\
usage: check PROJECT [--static] [--jobs JOBS] [--rules RULE ...]

run the checks

  PROJECT          the folder to check
  --static         run the fast checks only
  -j, --jobs JOBS
  --rules RULE     repeat to add more
  -h, --help       show this help
"""


def test_a_command_line_becomes_a_record() -> None:
    line = Argv("check", "src", "--static", "-j", "4", "--rules=a", "--rules=b")
    assert line >> parsed(Run) == Ok(
        Run(
            project=Path("src"),
            scope=Scope.STATIC,
            jobs=Jobs(4),
            rules=FrozenList("a", "b"),
        )
    )


def test_a_repeated_option_gathers_its_values() -> None:
    line = Argv("check", "src", "--rules", "a", "--rules", "b")
    found = raised(line >> parsed(Run))
    assert found.rules == FrozenList("a", "b")


def test_a_refusal_says_what_to_write_instead() -> None:
    refused = Argv("check", "src", "--jobs", "0") >> parsed(Run)
    assert isinstance(refused, Err)
    first, _, usage = refused.error.message.partition("\n")
    assert first == "check: --jobs: must be at least 1, got '0'"
    assert usage == HELP


def test_the_help_text_comes_from_the_record() -> None:
    shown = Argv("check", "--help") >> parsed(Run)
    assert isinstance(shown, Err)
    assert isinstance(shown.error, Help)
    assert shown.error.message == HELP
