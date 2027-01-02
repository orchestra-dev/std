from pathlib import Path
from typing import Final, assert_type, final

import pytest
from hypothesis import given, strategies

from std.codec import Codec, JsonValue, Utf8, Yaml, decode
from std.collections import FrozenList
from std.files import read
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline
lazy from std.collections import OrderedSequence


@final
@record
class Step:
    run: str


@final
@record
class Workflow:
    on: str
    steps: FrozenList[Step] = FrozenList()


_WORKFLOW: Final = Yaml(Workflow)


def _commands(workflow: Workflow) -> OrderedSequence[str]:
    return FrozenList.of(step.run for step in workflow.steps)


def test_one_yaml_decoder_handles_text_and_a_lazy_file_pipeline(
    tmp_path: Path,
) -> None:
    text = "on: push\nsteps:\n  - run: |\n      first\n      second\n"
    result = _WORKFLOW.parse(text)
    _ = assert_type(result, Result[Workflow, Malformed])
    assert result == Ok(
        Workflow(on="push", steps=FrozenList(Step(run="first\nsecond\n")))
    )
    assert not isinstance(_WORKFLOW, Codec)
    commands = read >> decode(Utf8) >> decode(_WORKFLOW) >> _commands
    _ = assert_type(
        commands, Pipeline[Path, OrderedSequence[str], OSError | Malformed]
    )
    path = tmp_path / "workflow.yml"
    assert (path >> commands > run).failing_as(type) == Err(FileNotFoundError)
    plan = path >> commands
    _ = path.write_text(text)
    assert (plan > run) == Ok(FrozenList("first\nsecond\n"))
    assert _WORKFLOW.parse("on: off") == Ok(Workflow(on="off"))


def test_only_plain_core_boolean_words_resolve_to_booleans() -> None:
    raw = "[on, OFF, Yes, no, true, True, TRUE, false, False, FALSE, \"true\", 'false', !!str true, tRuE]"
    assert Yaml(FrozenList[str | bool]).parse(raw) == Ok(
        FrozenList.of((
            "on",
            "OFF",
            "Yes",
            "no",
            True,
            True,
            True,
            False,
            False,
            False,
            "true",
            "false",
            "true",
            "tRuE",
        ))
    )
    assert Yaml(bool).parse('"true"') == Err(
        Malformed(message="Invalid YAML for bool: expected a valid boolean")
    )


def test_scalar_styles_and_explicit_core_tags_preserve_types() -> None:
    assert Yaml(FrozenList[int]).parse("[010, 0o10, 0x10, !!int '7']") == Ok(
        FrozenList(10, 8, 16, 7)
    )
    assert Yaml(FrozenList[float]).parse("[1e2, -.5, !!float 2]") == Ok(
        FrozenList(100.0, -0.5, 2.0)
    )
    assert Yaml(FrozenList[str | None]).parse(
        '[~, null, "null", "", 2026-01-01]'
    ) == Ok(FrozenList(None, None, "null", "", "2026-01-01"))
    assert Yaml(str | None).parse("") == Ok(None)
    assert Yaml(bool).parse("!!bool 'False'") == Yaml(bool).parse("false")


def test_schema_failures_use_the_yaml_field_path() -> None:
    text = "on: push\nsteps: [{run: false}]"
    failure = Err(
        Malformed(
            message="Invalid YAML for Workflow: steps[0].run: expected a valid string"
        )
    )
    assert _WORKFLOW.parse(text) == failure
    assert (text >> decode(_WORKFLOW) >> _commands > run) == failure


@pytest.mark.parametrize(
    ("text", "where"),
    [
        ("on: push\nsteps: [", "line 2, column 9"),
        ("on: !!bool maybe", "line 1, column 5"),
        ("on: !!timestamp 2024-02-30", "line 1, column 5"),
        ("on: !!int not-an-integer", "line 1, column 5"),
        ("on: !!python/object/apply:builtins.str [abc]", "line 1, column 5"),
        ("on: !local {key: value}", "line 1, column 5"),
        ("on: .NaN", "line 1, column 5"),
        ("on: 1e999", "line 1, column 5"),
        ("on: push\n---\non: release", "line 2, column 1"),
        ("on: push\r\nkey: a\x00b", "line 2, column 7"),
        ('on: "\\uD800"', "line 1, column 5"),
        ('on: push\nx: "\\UFFFFFFFF"', "line 2, column 7"),
        ("true: value", "line 1, column 1"),
        ("[1, 2]: value", "line 1, column 1"),
        ("[" * 129 + "]" * 129, "line 1, column 129"),
    ],
)
def test_invalid_yaml_reports_the_location(text: str, where: str) -> None:
    result = Yaml(JsonValue).parse(text)
    assert isinstance(result, Err)
    assert result.error.message.startswith(f"Invalid YAML at {where},")


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("on: push\n'on': pull_request", "line 2, column 1, duplicate key"),
        ("job: {x: 1, x: 2}", "line 1, column 13, duplicate key"),
        (
            "on: &word push\nother: *word",
            "line 2, column 8, aliases are unsupported",
        ),
        ("on: &loop [*loop]", "line 1, column 12, aliases are unsupported"),
    ],
)
def test_duplicate_keys_and_aliases_fail_at_the_offending_token(
    text: str,
    reason: str,
) -> None:
    assert _WORKFLOW.parse(text) == Err(
        Malformed(message=f"Invalid YAML at {reason}")
    )


def test_byte_input_keeps_utf8_errors_separate() -> None:
    plan = decode(Utf8) >> decode(_WORKFLOW)
    assert (b"on: push" >> plan > run) == Ok(Workflow(on="push"))
    assert (b"on: \xff" >> plan > run) == Err(
        Malformed(message="Invalid UTF-8 at byte 4")
    )


@given(strategies.text())
def test_yaml_strings_round_trip_quoted_text(text: str) -> None:
    escaped = "".join(f"\\U{ord(character):08x}" for character in text)
    assert Yaml(str).parse(f'"{escaped}"') == Ok(text)
