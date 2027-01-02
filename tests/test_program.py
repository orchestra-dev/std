from pathlib import Path
from sys import executable
from typing import Literal, final

import pytest

from std.codec import Variables, decode
from std.collections import (
    FrozenList,
    FrozenOrderedDict,
    OrderedMapping,
    OrderedSequence,
)
from std.command import Argv, executed
from std.effect import Environment
from std.program import (
    ARGV,
    Flag,
    Help,
    OneOf,
    Option,
    Positional,
    Usage,
    about,
    parsed,
    program,
)
from std.record import record
from std.result import Err, Ok, Result, raised
from std.runtime import run
from std.schema import Malformed, Whole
from std.stream import step
from tests.launching import HELPERS


@final
class Port(Whole, least=1, most=65535): ...


@final
@about("copy files")
@record
class CopyFiles:
    target: Positional[Path] = Positional()
    sources: Positional[FrozenList[Path]] = Positional(metavar="SOURCE")
    style: Option[Literal["fast", "safe"]] = Option(default="safe")
    chosen: Option[FrozenList[int]] = Option(default=FrozenList[int]())
    loud: Flag[Literal["yes", "no"]] = Flag(on="yes", default="no")


@final
@record
class Show:
    name: Option[str] = Option(short="-n")


@final
@record
class Pull:
    pr: Option[int] = Option()


@final
@record
class Promoted:
    promote: Option[int] = Option(text="the merged pull request")
    merge_plan: Option[Path] = Option(metavar="FILE")


@final
@record
class Publish:
    plan: Positional[Path] = Positional()
    scope: OneOf[Pull | Promoted | None] = OneOf(default=None)


@final
@record
class Cases:
    case: Option[FrozenList[str]] = Option()


@final
@record
class Select:
    selection: OneOf[Pull | Cases] = OneOf()
    jobs: Option[int] = Option(default=1)


@final
@record
class Twice:
    pr: Option[int] = Option()
    scope: OneOf[Pull | Cases] = OneOf()


@final
@record
class Undeclared:
    name: str


@final
@record
class Settings:
    home: Path
    library_port: Port = Port(8080)


def refusal(found: Result[object, Usage | Help], /) -> str:
    assert isinstance(found, Err)
    assert isinstance(found.error, Usage)
    first, _, _ = found.error.message.partition("\n")
    return first


def test_positionals_options_and_flags_mix_in_any_order() -> None:
    line = Argv("cp", "--loud", "to", "a", "--chosen", "1", "b", "--chosen=-2")
    assert line >> parsed(CopyFiles) == Ok(
        CopyFiles(
            target=Path("to"),
            sources=FrozenList(Path("a"), Path("b")),
            style="safe",
            chosen=FrozenList(1, -2),
            loud="yes",
        )
    )


def test_words_after_the_double_dash_are_positional() -> None:
    line = Argv("cp", "to", "--", "--loud", "--", "-h")
    found = raised(line >> parsed(CopyFiles))
    assert found.sources == FrozenList(Path("--loud"), Path("--"), Path("-h"))
    assert found.loud == "no"


@pytest.mark.parametrize(
    ("words", "reason"),
    [
        (("to",), "cp: missing SOURCE"),
        (("to", "a", "--odd"), "cp: unknown option --odd"),
        (("to", "a", "--loud=yes"), "cp: --loud takes no value"),
        (("to", "a", "--style"), "cp: --style needs a value"),
        (("to", "a", "--style", "--loud"), "cp: --style needs a value"),
        (
            ("to", "a", "--style=fast", "--style=safe"),
            "cp: --style is given twice",
        ),
        (
            ("to", "a", "--style=odd"),
            "cp: --style: input should be 'fast' or 'safe', got 'odd'",
        ),
    ],
)
def test_a_wrong_command_line_is_refused(
    words: OrderedSequence[str],
    reason: str,
) -> None:
    assert refusal(Argv("cp", *words) >> parsed(CopyFiles)) == reason


@pytest.mark.parametrize(
    "words", [("-n", "x"), ("-nx",), ("-n=x",), ("--name", "x"), ("--name=x",)]
)
def test_an_option_takes_its_value_in_every_form(
    words: OrderedSequence[str],
) -> None:
    assert Argv("show", *words) >> parsed(Show) == Ok(Show(name="x"))


def test_an_empty_argument_is_kept() -> None:
    assert Argv("show", "--name", "") >> parsed(Show) == Ok(Show(name=""))
    found = raised(Argv("cp", "to", "") >> parsed(CopyFiles))
    assert found.sources == FrozenList(Path())


def test_the_help_shows_defaults_and_allowed_values() -> None:
    shown = Argv("cp", "-h") >> parsed(CopyFiles)
    assert isinstance(shown, Err)
    assert (
        shown.error.message
        == """\
usage: cp TARGET SOURCE ... [--style fast|safe] [--chosen CHOSEN ...] [--loud]

copy files

  TARGET
  SOURCE
  --style fast|safe  (default: safe)
  --chosen CHOSEN
  --loud
  -h, --help         show this help
"""
    )


def test_an_unexpected_argument_is_refused() -> None:
    line = Argv("show", "-nx", "more")
    assert refusal(line >> parsed(Show)) == "show: unexpected argument 'more'"


def test_a_union_of_records_gives_named_commands() -> None:
    either = parsed(CopyFiles | Show)
    assert Argv("do", "show", "-nx") >> either == Ok(Show(name="x"))
    assert raised(Argv("do", "copy-files", "to", "a") >> either) == CopyFiles(
        target=Path("to"), sources=FrozenList(Path("a"))
    )
    assert refusal(Argv("do") >> either) == "do: missing a command"
    assert refusal(Argv("do", "x") >> either) == "do: unknown command 'x'"
    assert refusal(Argv("do", "show") >> either) == "do show: missing --name"
    listed = Argv("do", "-h") >> either
    assert isinstance(listed, Err)
    assert isinstance(listed.error, Help)
    assert "  copy-files  copy files\n  show\n" in listed.error.message


def test_a_module_run_as_a_package_is_named_after_it() -> None:
    line = Argv("/srv/checks/__main__.py", "x")
    assert refusal(line >> parsed(Show)).startswith("checks: ")


type Copying = CopyFiles | Show
type Work = Copying | Publish
type Shape = Literal["line", "ring"]


@final
@record
class Draw:
    shape: Option[Shape] = Option()


def test_a_named_union_of_commands_reads_like_the_union() -> None:
    assert Argv("do", "show", "--name", "x") >> parsed(Work) == Ok(
        Show(name="x")
    )
    shown = Argv("do", "--help") >> parsed(Work)
    assert shown == Argv("do", "--help") >> parsed(CopyFiles | Show | Publish)


def test_a_named_type_shows_its_choices() -> None:
    assert Argv("draw", "--shape", "ring") >> parsed(Draw) == Ok(
        Draw(shape="ring")
    )
    shown = Argv("draw", "--help") >> parsed(Draw)
    assert isinstance(shown, Err)
    assert "--shape line|ring" in shown.error.message


@pytest.mark.parametrize(
    ("words", "scope"),
    [
        ((), None),
        (("--pr", "7"), Pull(pr=7)),
        (
            ("--merge-plan=m", "--promote", "7"),
            Promoted(promote=7, merge_plan=Path("m")),
        ),
    ],
)
def test_one_of_several_records_is_chosen_by_its_options(
    words: OrderedSequence[str],
    scope: Pull | Promoted | None,
) -> None:
    line = Argv("publish", "plan", *words)
    assert line >> parsed(Publish) == Ok(
        Publish(plan=Path("plan"), scope=scope)
    )


@pytest.mark.parametrize(
    ("words", "reason"),
    [
        (
            ("--pr", "7", "--promote", "8"),
            "--pr and --promote cannot be used together",
        ),
        (
            ("--promote", "8"),
            "missing --merge-plan, which goes with --promote",
        ),
        (
            ("--merge-plan", "m"),
            "missing --promote, which goes with --merge-plan",
        ),
        (("--pr", "7", "--pr", "8"), "--pr is given twice"),
    ],
)
def test_options_of_two_records_cannot_mix(
    words: OrderedSequence[str],
    reason: str,
) -> None:
    line = Argv("publish", "plan", *words)
    assert refusal(line >> parsed(Publish)) == f"publish: {reason}"


def test_a_choice_without_a_default_has_to_be_made() -> None:
    found = raised(Argv("x", "--case=a", "--case=b") >> parsed(Select))
    assert found == Select(selection=Cases(case=FrozenList("a", "b")), jobs=1)
    assert refusal(Argv("x") >> parsed(Select)) == "x: missing --pr or --case"


def test_the_chosen_record_reads_as_plain_values() -> None:
    line = Argv("x", "plan", "--promote", "7", "--merge-plan", "m")
    match raised(line >> parsed(Publish)).scope:
        case Promoted() as scope:
            assert scope.promote == int("7")
            assert scope.merge_plan == Path("m")
        case _:
            pytest.fail("the options name a promotion")
    match raised(Argv("x", "--pr", "7") >> parsed(Select)).selection:
        case Pull() as selection:
            assert selection.pr == int("7")
        case _:
            pytest.fail("the options name a pull request")


def test_the_help_shows_which_options_exclude_each_other() -> None:
    shown = Argv("publish", "-h") >> parsed(Publish)
    assert isinstance(shown, Err)
    first, _, _ = shown.error.message.partition("\n")
    assert first == (
        "usage: publish PLAN [--pr PR | --promote PROMOTE --merge-plan FILE]"
    )


def test_two_fields_cannot_share_a_spelling() -> None:
    with pytest.raises(TypeError, match="Two fields are written --pr"):
        _ = Argv("x") >> parsed(Twice)


def test_a_field_without_a_kind_cannot_be_an_argument() -> None:
    with pytest.raises(TypeError, match="Declare name as"):
        _ = Argv("x") >> parsed(Undeclared)


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (
            FrozenOrderedDict(("HOME", "/a")),
            Ok(Settings(home=Path("/a"), library_port=Port(8080))),
        ),
        (
            FrozenOrderedDict(("HOME", "/a"), ("LIBRARY_PORT", "90")),
            Ok(Settings(home=Path("/a"), library_port=Port(90))),
        ),
        (
            FrozenOrderedDict(("LIBRARY_PORT", "90")),
            Err(Malformed(message="HOME is not set")),
        ),
        (
            FrozenOrderedDict(("HOME", "/a"), ("LIBRARY_PORT", "0")),
            Err(Malformed(message="LIBRARY_PORT: must be between 1 and 65535")),
        ),
    ],
)
def test_settings_come_from_the_environment(
    given: OrderedMapping[str, str],
    expected: Result[Settings, Malformed],
) -> None:
    settings = Environment.need() >> decode(Variables(Settings))
    found = settings > run(environment=given)
    assert found == expected


def test_a_setting_reads_as_its_plain_value() -> None:
    given = FrozenOrderedDict(("HOME", "/a"), ("LIBRARY_PORT", "90"))
    settings = Environment.need() >> decode(Variables(Settings))
    found = raised(settings > run(environment=given))
    assert found.home == Path("/a")
    assert found.library_port == Port(90)


@step
def checked_name(given: Show) -> Result[str, Malformed]:
    match given.name:
        case "bad":
            return Err(Malformed(message="a bad name"))
        case name:
            return Ok(name)


@pytest.mark.parametrize(
    ("words", "status", "output", "errors"),
    [
        (("-n", "good"), 0, "", ""),
        (("-n", "bad"), 65, "", "a bad name\n"),
        (("--help",), 0, "usage: test_program.py --name NAME\n", ""),
        ((), 2, "", "test_program.py: missing --name\n"),
    ],
)
def test_a_program_ends_with_a_status(
    words: OrderedSequence[str],
    status: int,
    output: str,
    errors: str,
) -> None:
    line = Argv(executable, "-m", "tests.test_program", *words)
    ended = raised(line >> executed(env_add=HELPERS) > run)
    assert ended.status == status
    assert ended.stdout.decode().startswith(output)
    assert ended.stderr.decode().startswith(errors)


if __name__ == "__main__":
    raise SystemExit(
        ARGV >> parsed(Show) >> checked_name > program(codes={Malformed: 65})
    )
