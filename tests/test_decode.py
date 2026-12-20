from asyncio import create_subprocess_exec
from datetime import UTC, date, datetime
from math import inf
from sys import executable
from typing import Annotated, Final, Literal, Never, TypedDict, final
lazy from collections.abc import Callable, Mapping, Sequence

import pytest
from hypothesis import given, strategies
from pydantic import Field, Strict, TypeAdapter

from std.codec import (
    Recoverable,
    as_type,
    as_value,
    decode_text,
    json,
    toml,
)
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import effect
from std.record import record
from std.result import Err, Ok, Result, raised
from std.runtime import run
from std.schema import (
    Length,
    Malformed,
    Pattern,
    Range,
    camel,
    kebab,
    keyed,
    pascal,
)
from tests.core_records import Case

TABLE: Final = '{"a": 1}'
A_IS_ONE: Final = Ok(FrozenOrderedDict.of({"a": 1}))


class Pair(TypedDict, closed=True):
    a: int
    b: int


class Entry(TypedDict, total=False, extra_items=toml.Value):
    path: Recoverable[str]
    names: Recoverable[Sequence[str]]


@final
@record
class Owner:
    name: str


@final
@record
class Tool:
    version: int
    owner: Owner
    built: datetime


@final
@record
class Scores:
    points: FrozenList[int]


class Counted(TypedDict, extra_items=int):
    a: int


class Left(TypedDict, closed=True):
    kind: int


class Right(TypedDict, closed=True):
    kind: int


@final
@record
class Fault:
    case: str


@final
@record
class Faults:
    fault: FrozenList[Fault]


@final
@record
class Renamed:
    wire: Annotated[int, Field(alias="wire-key")]


type Level = Literal["low", "high"]


class Levels(TypedDict, closed=True):
    default: Level
    overrides: Mapping[str, Level]


@final
@record
class Choices:
    levels: FrozenList[Level]


@final
@record
class Twos:
    twos: FrozenList[Literal[2]]


@final
@record
class Two:
    two: Literal[2]


@final
@record
class Leaf:
    name: str
    count: int


@final
@record
class Tree:
    name: str
    level: float
    leaves: FrozenList[Leaf]
    counts: FrozenOrderedDict[str, int]
    owner: str | None = None
    child: Leaf | None = None


@final
@record
class Measured:
    level: float


@final
@keyed(kebab)
@record
class Wired:
    kind_name: str


INT64: Final = 2**63
NAMES: Final = strategies.text()
COUNTS: Final = strategies.integers(min_value=-INT64, max_value=INT64 - 1)
LEAVES: Final = strategies.builds(Leaf, name=NAMES, count=COUNTS)
TREES: Final = strategies.builds(
    Tree,
    name=NAMES,
    level=strategies.floats(allow_nan=False, allow_infinity=False),
    leaves=strategies.lists(LEAVES).map(FrozenList),
    counts=strategies.dictionaries(NAMES, COUNTS).map(FrozenOrderedDict.of),
    owner=strategies.none() | NAMES,
    child=strategies.none() | LEAVES,
)


def message(decoded: Result[object, Malformed]) -> str:
    assert isinstance(decoded, Err)
    return decoded.error.message


def value[T](decoded: Result[T, Malformed]) -> T:
    assert isinstance(decoded, Ok)
    return decoded.value


def test_toml_requires_the_declared_field_type() -> None:
    assert (toml.decode("enabled = true") >> as_type[dict[str, bool]]) == Ok(
        FrozenOrderedDict.of({"enabled": True})
    )
    assert message(
        toml.decode('enabled = "true"') >> as_type[dict[str, bool]]
    ) == ("Invalid data for dict: enabled: expected a valid boolean")


def test_toml_syntax_error_reports_location_without_content() -> None:
    found = message(toml.decode("private_value = 1\nprivate_value = 2\n"))
    assert found == "Invalid TOML at line 2, column 18"


def test_toml_keeps_infinity_and_dates() -> None:
    assert toml.decode("limit = inf") == Ok(
        FrozenOrderedDict.of({"limit": inf})
    )
    assert toml.decode("on = 2026-12-11") == Ok(
        FrozenOrderedDict.of({"on": date(2026, 12, 11)})
    )


@pytest.mark.parametrize(
    "schema", FrozenList((dict[str, object], list[list[object]], int | object))
)
def test_a_schema_that_allows_untyped_values_is_refused(
    schema: type[object],
) -> None:
    name = getattr(schema, "__name__", "")
    refusal = f"The schema for {name} allows untyped values"
    assert message(json.decode(TABLE) >> as_type[schema]) == refusal
    assert message(as_type[schema](FrozenOrderedDict[str, int]())) == refusal


def test_a_schema_typing_its_added_fields_is_accepted() -> None:
    assert (json.decode('{"a": 1, "b": 2}') >> as_type[Counted]) == Ok(
        FrozenOrderedDict.of({"a": 1, "b": 2})
    )


def test_a_schema_that_does_not_compile_is_malformed() -> None:
    assert message(
        as_type[list[Annotated[Left | Right, Field(discriminator="kind")]]](1)
    ).startswith("The schema for list doesn't compile: ")


@pytest.mark.parametrize(
    "schema",
    FrozenList((
        Annotated[str, Field(pattern=r"abc\Z")],
        Annotated[Literal[2], Strict()],
    )),
    ids=FrozenList(("regex", "strict literal")),
)
def test_a_schema_that_fails_to_build_is_malformed(
    schema: type[object],
) -> None:
    assert message(as_type[schema]("abc")).startswith("The schema for ")


@pytest.mark.parametrize(
    ("text", "schema", "expected"),
    FrozenList((
        ("2", Literal[2], 2),
        ("true", Literal[True], True),
        ('"a"', Literal[2, "a"], "a"),
    )),
    ids=FrozenList(("int", "bool", "mixed")),
)
def test_a_literal_accepts_its_exact_value(
    text: str, schema: type[object], expected: object
) -> None:
    assert (json.decode(text) >> as_type[schema]) == Ok(expected)
    assert as_type[schema](expected) == Ok(expected)


@pytest.mark.parametrize(
    ("text", "data", "schema"),
    FrozenList((
        ("2.0", 2.0, Literal[2]),
        ("true", True, Literal[1]),
        ("1", 1, Literal[True]),
        ("1.0", 1.0, Literal[1]),
        ("2.0", 2.0, Literal[2, "a"]),
    )),
    ids=FrozenList(("float", "bool", "int for bool", "float one", "mixed")),
)
def test_a_literal_refuses_an_equal_value_of_another_type(
    text: str, data: object, schema: type[object]
) -> None:
    assert message(json.decode(text) >> as_type[schema]).startswith(
        "Invalid data for "
    )
    assert message(as_type[schema](data)).startswith("Invalid data for ")


@pytest.mark.parametrize("schema", FrozenList((Literal[1, 2, "a"],)))
def test_a_literal_refusal_lists_every_member(schema: type[object]) -> None:
    assert message(json.decode("2.0") >> as_type[schema]) == (
        "Invalid data for Literal: expected 1, 2 or 'a'"
    )


def test_a_literal_alias_used_in_two_fields_decodes() -> None:
    decoded = (
        json.decode('{"default":"low","overrides":{"k":"high"}}')
        >> as_type[Levels]
    )
    assert decoded == Ok({"default": "low", "overrides": {"k": "high"}})


def test_a_frozen_record_of_literal_aliases_round_trips() -> None:
    choices = Choices(levels=FrozenList(("high", "low")))
    restored = value(
        json.decode(value(as_value[json.Value](choices) >> json.encode))
        >> as_type[Choices]
    )
    assert restored.levels == choices.levels


def test_a_literal_field_refuses_a_float_from_toml() -> None:
    assert message(toml.decode("two = 2.0") >> as_type[Two]) == (
        "Invalid data for Two: two: expected 2"
    )
    assert value(toml.decode("two = 2") >> as_type[Two]).two == 2


def test_a_list_of_literals_refuses_a_float_member() -> None:
    assert message(json.decode('{"twos": [2.0]}') >> as_type[Twos]) == (
        "Invalid data for Twos: twos[0]: expected 2"
    )
    assert value(json.decode('{"twos": [2]}') >> as_type[Twos]).twos == (
        FrozenList((2,))
    )


@pytest.mark.parametrize("token", FrozenList(("NaN", "Infinity", "-Infinity")))
def test_json_rejects_non_json_number_literals(token: str) -> None:
    assert message(json.decode(f"[{token}]") >> as_type[list[float]]) == (
        "Invalid JSON number literal"
    )


def test_json_keeps_non_json_number_literals_inside_strings() -> None:
    source = r'["NaN \"Infinity\"", "-Infinity"]'
    assert value(json.decode(source) >> as_type[list[str]]) == [
        'NaN "Infinity"',
        "-Infinity",
    ]


def test_json_decodes_strictly_into_any_json_value() -> None:
    assert (json.decode(TABLE) >> as_type[dict[str, json.Value]]) == A_IS_ONE
    assert message(json.decode('{"a": "1"}') >> as_type[dict[str, int]]) == (
        "Invalid data for dict: a: expected a valid integer"
    )


def test_a_refusal_names_each_path_and_kind() -> None:
    assert message(json.decode('{"a": "1", "b": "2"}') >> as_type[Pair]) == (
        "Invalid data for Pair: a: expected a valid integer;"
        " b: expected a valid integer"
    )
    assert message(as_type[Pair](1)) == (
        "Invalid data for Pair: expected an object"
    )


def test_a_refusal_names_a_wrong_type_by_its_full_path() -> None:
    (only,) = value(
        toml.decode('[[fault]]\ncase = "a"') >> as_type[Faults]
    ).fault
    assert only.case == "a"
    assert message(
        toml.decode('[[fault]]\ncase = "a"\n[[fault]]\ncase = 3\nextra = 1')
        >> as_type[Faults]
    ) == (
        "Invalid data for Faults: fault[1].case: expected a valid string;"
        " fault[1].extra: unknown field"
    )


def test_a_missing_field_reads_missing() -> None:
    assert message(json.decode(TABLE) >> as_type[Pair]) == (
        "Invalid data for Pair: b: missing"
    )


def test_a_renamed_field_is_named_by_its_wire_key() -> None:
    assert value(json.decode('{"wire-key": 1}') >> as_type[Renamed]).wire == 1
    assert message(json.decode('{"wire-key": "1"}') >> as_type[Renamed]) == (
        "Invalid data for Renamed: wire-key: expected a valid integer"
    )


@pytest.mark.parametrize(
    "schema", FrozenList((Annotated[Pair, Field(strict=True)],))
)
def test_an_annotated_schema_is_named_by_its_underlying_type(
    schema: type[Pair],
) -> None:
    assert message(json.decode(TABLE) >> as_type[schema]) == (
        "Invalid data for Pair: b: missing"
    )


def test_a_refusal_lists_ten_errors_and_counts_the_rest() -> None:
    found = message(json.decode(f'[{'"a", ' * 11}"a"]') >> as_type[list[int]])
    listed = "; ".join(
        f"[{index}]: expected a valid integer" for index in range(10)
    )
    assert found == f"Invalid data for list: {listed}; and 2 more"


def surrounded(text: str) -> str:
    return f"q{text}q"


@given(strategies.text(alphabet="xyz", min_size=1).map(surrounded))
def test_a_refusal_quotes_no_value_from_the_input(text: str) -> None:
    refusal = message(
        as_type[Faults]({
            "fault": [{"case": 1}, {"case": text, text: text}],
            "a": text,
        })
    )
    assert text not in refusal.replace(f"fault[1].{text}: unknown field", "")


def test_a_recoverable_field_reads_as_none_when_invalid() -> None:
    assert (
        toml.decode('path = 1\nnames = ["a"]\nother = 2') >> as_type[Entry]
    ) == Ok(FrozenOrderedDict.of({"path": None, "names": ["a"], "other": 2}))
    assert (toml.decode('path = "a.py"') >> as_type[Entry]) == Ok(
        FrozenOrderedDict.of({"path": "a.py"})
    )


def test_a_malformed_value_names_its_origin() -> None:
    assert Malformed(message="Invalid JSON").at("a.json") == Malformed(
        message="a.json: Invalid JSON"
    )


def test_a_record_rejects_an_undeclared_key() -> None:
    assert message(
        json.decode('{"name": "a", "extra": 1}') >> as_type[Owner]
    ) == ("Invalid data for Owner: extra: unknown field")


def test_configured_records_reject_undeclared_keys_by_default() -> None:
    @final
    @record()
    class Defaults:
        name: str

    @final
    @record(unknown="forbid")
    class Explicit:
        name: str

    data = json.decode('{"name": "a", "extra": 1}')
    assert message(data >> as_type[Defaults]) == (
        "Invalid data for Defaults: extra: unknown field"
    )
    assert message(data >> as_type[Explicit]) == (
        "Invalid data for Explicit: extra: unknown field"
    )


def test_a_report_reads_only_its_declared_fields() -> None:
    @final
    @record(unknown="ignore")
    class Finding:
        rule_id: str

    @final
    @record(unknown="ignore")
    @keyed(kebab)
    class Report:
        main_finding: Finding
        owner: Owner

    report = '{"main-finding": {"rule_id": "a", "line": 3}, "owner": {"name": "b"}, "version": 1}'
    read = raised(json.decode(report) >> as_type[Report])
    assert (read.main_finding.rule_id, read.owner) == ("a", Owner(name="b"))
    assert not hasattr(read, "version")
    assert not hasattr(read.main_finding, "line")
    bad_fields = (
        '{"main-finding": {"rule_id": 3}, "owner": {"name": "b", "typo": 1}}'
    )
    assert message(json.decode(bad_fields) >> as_type[Report]) == (
        "Invalid data for Report: main-finding.rule_id: expected a valid string"
        "; owner.typo: unknown field"
    )


def test_a_record_accepts_its_declared_keys() -> None:
    assert (json.decode('{"name": "a"}') >> as_type[Owner]) == Ok(
        Owner(name="a")
    )


BUILT: Final = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)


def test_json_toml_and_a_mapping_decode_the_same_record() -> None:
    expected = Ok(Tool(version=1, owner=Owner(name="a"), built=BUILT))
    assert (
        json.decode(
            '{"version": 1, "owner": {"name": "a"}, "built": "2026-12-11T09:30Z"}'
        )
        >> as_type[Tool]
    ) == expected
    assert (
        toml.decode(
            'version = 1\nowner = { name = "a" }\nbuilt = 2026-12-11T09:30:00Z'
        )
        >> as_type[Tool]
    ) == expected
    tool = value(
        as_type[Tool]({"version": 1, "owner": {"name": "a"}, "built": BUILT})
    )
    assert Ok(tool) == expected
    assert (tool.version, tool.owner.name, tool.built) == (1, "a", BUILT)


def test_a_mapping_decodes_into_a_record_strictly() -> None:
    assert message(
        as_type[Tool]({"version": "1", "owner": {"name": "a"}, "built": BUILT})
    ) == ("Invalid data for Tool: version: expected a valid integer")


def test_data_that_does_not_serialise_is_malformed() -> None:
    assert message(as_type[dict[str, int]]({"a": object()})) == (
        "Invalid data for dict: a: expected a valid integer"
    )


def test_a_frozen_mapping_validates_as_a_mapping() -> None:
    assert (
        as_type[Mapping[str, int]](FrozenOrderedDict.of({"a": 1})) == A_IS_ONE
    )


def test_a_frozen_list_field_decodes_from_toml_and_json() -> None:
    expected = Ok(Scores(points=FrozenList((1, 2))))
    from_toml = toml.decode("points = [1, 2]") >> as_type[Scores]
    from_json = json.decode('{"points": [1, 2]}') >> as_type[Scores]
    assert (from_toml, from_json) == (expected, expected)
    assert (
        type(value(from_toml).points)
        is type(value(from_json).points)
        is FrozenList
    )


def test_json_bytes_decode_as_their_text() -> None:
    text = '{"name": "å"}'
    expected = Ok(Owner(name="å"))
    assert (
        (decode_text(text.encode()) >> json.decode >> as_type[Owner])
        == (json.decode(text) >> as_type[Owner])
        == expected
    )


@pytest.mark.parametrize(
    ("text", "refusal"),
    [
        (
            "[",
            "Invalid JSON for Value: invalid JSON: Expecting value: line 1 column 2 (char 1)",
        ),
        ('"2"', "Invalid data for int: expected a valid integer"),
        ("NaN", "Invalid JSON number literal"),
        ("Infinity", "Invalid JSON number literal"),
        ("-Infinity", "Invalid JSON number literal"),
    ],
)
def test_json_bytes_keep_text_diagnostics(text: str, refusal: str) -> None:
    assert (
        message(decode_text(text.encode()) >> json.decode >> as_type[int])
        == message(json.decode(text) >> as_type[int])
        == refusal
    )


def test_json_bytes_report_invalid_utf8_before_json_or_schema_errors() -> None:
    source = b'[NaN, "\xc3\xa5\xff"]'
    found = decode_text(source) >> json.decode >> as_type[object]
    assert isinstance(found, Err)
    assert found.error.at("tool stdout").message == (
        "tool stdout: Invalid UTF-8 at byte 9"
    )


def test_toml_bytes_decode_as_their_text() -> None:
    text = '[[fault]]\ncase = "\u00e5"'
    assert (decode_text(text.encode()) >> toml.decode >> as_type[Faults]) == (
        toml.decode(text) >> as_type[Faults]
    )


def test_toml_bytes_that_are_not_utf8_name_the_byte_only() -> None:
    assert message(
        decode_text(b'case = "\xff\xfe"') >> toml.decode >> as_type[Fault]
    ) == ("Invalid UTF-8 at byte 8")


def test_a_constrained_core_record_decodes_by_its_wire_keys() -> None:
    assert (toml.decode('kind-name = "ab"') >> as_type[Case]) == Ok(
        Case(kind_name="ab")
    )


def test_a_constraint_accepts_the_values_at_its_bounds() -> None:
    decoded = value(
        toml.decode('kind-name = "abc"\nhits = [1, 2]\nlevel = 9')
        >> as_type[Case]
    )
    assert (decoded.kind_name, decoded.hits, decoded.level) == (
        "abc",
        FrozenList((1, 2)),
        9,
    )


def test_a_renamed_record_refuses_its_python_names() -> None:
    assert message(toml.decode('kind_name = "ab"') >> as_type[Case]) == (
        "Invalid data for Case: kind-name: missing; kind_name: unknown field"
    )


@pytest.mark.parametrize(
    ("text", "refused"),
    [
        (
            'kind-name = "abcd"',
            "kind-name: string should have at most 3 characters",
        ),
        (
            'kind-name = ""',
            "kind-name: string should have at least 1 character",
        ),
        (
            'kind-name = "A"',
            "kind-name: string should match pattern '^[a-z]+$'",
        ),
        (
            'kind-name = "a"\nhits = [1, 2, 3]',
            "hits: tuple should have at most 2 items after validation, not 3",
        ),
        (
            'kind-name = "a"\nlevel = 10',
            "level: expected less than or equal to 9",
        ),
        (
            'kind-name = "a"\nlevel = -1',
            "level: expected greater than or equal to 0",
        ),
    ],
)
def test_a_constraint_refuses_a_value_outside_it(
    text: str, refused: str
) -> None:
    assert message(toml.decode(text) >> as_type[Case]) == (
        f"Invalid data for Case: {refused}"
    )


def test_a_length_and_a_pattern_bound_a_string() -> None:
    bounded = TypeAdapter(
        Annotated[str, Length(least=1, most=3), Pattern(regex="^a")]
    )
    assert bounded.core_schema == {
        "type": "str",
        "min_length": 1,
        "max_length": 3,
        "pattern": "^a",
    }


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (Length(least=2, most=5), Length(most=3)),
        (Length(most=3), Length(least=2, most=5)),
    ],
)
def test_repeated_lengths_keep_both_stricter_bounds(
    first: Length, second: Length
) -> None:
    @final
    @record
    class Bounded:
        text: Annotated[str, first, second]
        items: Annotated[FrozenList[int], first, second]

    assert (
        json.decode('{"text":"ab","items":[1,2,3]}') >> as_type[Bounded]
    ) == Ok(Bounded(text="ab", items=FrozenList((1, 2, 3))))
    assert isinstance(
        (json.decode('{"text":"a","items":[1,2]}') >> as_type[Bounded]), Err
    )
    assert isinstance(
        (json.decode('{"text":"ab","items":[1,2,3,4]}') >> as_type[Bounded]),
        Err,
    )


def test_contradictory_lengths_admit_no_value() -> None:
    @final
    @record
    class Bounded:
        text: Annotated[str, Length(least=2), Length(most=1)]

    assert isinstance((json.decode('{"text":"a"}') >> as_type[Bounded]), Err)
    assert isinstance((json.decode('{"text":"ab"}') >> as_type[Bounded]), Err)


def test_a_range_leaves_out_the_bound_it_does_not_set() -> None:
    assert TypeAdapter(Annotated[int, Range(least=0)]).core_schema == {
        "type": "int",
        "ge": 0,
    }
    assert TypeAdapter(Annotated[float, Range(most=1.5)]).core_schema == {
        "type": "float",
        "le": 1.5,
    }


def test_a_length_bounds_the_items_inside_a_frozen_list() -> None:
    items = {
        "type": "tuple",
        "items_schema": [{"type": "int"}],
        "variadic_item_index": 0,
    }
    assert TypeAdapter(
        Annotated[FrozenList[int], Length(most=2)]
    ).core_schema == {
        "type": "function-after",
        "function": {"type": "no-info", "function": FrozenList},
        "schema": {**items, "min_length": 0, "max_length": 2},
        "serialization": {
            "type": "function-plain",
            "function": tuple,
            "info_arg": False,
            "return_schema": items,
        },
    }


def test_a_constraint_on_a_type_it_cannot_bound_is_malformed() -> None:
    @final
    @record
    class Miscounted:
        count: Annotated[int, Length(most=1)]

    assert message(
        json.decode('{"count": 1}') >> as_type[Miscounted]
    ).startswith("The schema for Miscounted doesn't compile: ")


def test_a_record_refuses_an_undeclared_key_under_its_wire_keys() -> None:
    @final
    @keyed(kebab)
    @record
    class Renamed:
        kind_name: str

    assert (json.decode('{"kind-name": "a"}') >> as_type[Renamed]) == Ok(
        Renamed(kind_name="a")
    )
    extra = '{"kind-name": "a", "extra": 1}'
    assert message(json.decode(extra) >> as_type[Renamed]) == (
        "Invalid data for Renamed: extra: unknown field"
    )


@pytest.mark.parametrize(
    ("convert", "wire"),
    [(kebab, "kind-name"), (camel, "kindName"), (pascal, "KindName")],
)
def test_a_case_converter_renames_a_python_name(
    convert: Callable[[str], str], wire: str
) -> None:
    assert convert("kind_name") == wire


def test_a_renaming_map_renames_only_the_fields_it_lists() -> None:
    @final
    @keyed({"kind_name": "kind"})
    @record
    class Listed:
        kind_name: str
        level: int

    assert (json.decode('{"kind": "a", "level": 1}') >> as_type[Listed]) == Ok(
        Listed(kind_name="a", level=1)
    )


BLOCKED: Final = "import sys\nsys.modules['pydantic'] = None\nsys.modules['pydantic_core'] = None\n"
CORE: Final = (
    "collections result record schema schedule effect stream runtime"
    " telemetry files command"
)
DECODING: Final = (
    "try:\n"
    "    from std.codec import as_type\n"
    "    as_type[int](1)\n"
    "except ImportError:\n"
    "    sys.exit(0)\n"
    "sys.exit(1)\n"
)


@effect
async def exit_code(script: str) -> Result[int, Never]:
    process = await create_subprocess_exec(executable, "-c", script)
    return Ok(await process.wait())


def test_only_record_conversion_needs_pydantic() -> None:
    core = "".join(f"import std.{name}\n" for name in CORE.split())
    assert run(exit_code(BLOCKED + core)) == Ok(0)
    assert run(exit_code(BLOCKED + DECODING)) == Ok(0)


FIELD_DECLARATIONS: Final = (
    "from typing import get_type_hints\n"
    "from tests.codec_records import Edit, Entry, Reference, TomlEntry\n"
    "from std.schema import TextForm\n"
    "from std.codec import json, toml\n"
    "assert json.decode(json.encode({'x': 1}).value).value == {'x': 1}\n"
    "assert toml.decode(toml.encode({'x': 1}).value).value == {'x': 1}\n"
    "assert get_type_hints(Entry, include_extras=True)['edit'] == json.Text[Edit]\n"
    "assert get_type_hints(TomlEntry, include_extras=True)['edit'] == toml.Text[Edit]\n"
    "assert get_type_hints(Edit, include_extras=True)['source'] == TextForm[Reference]\n"
    "assert 'std.codec._model' not in sys.modules\n"
)


def test_codec_field_declarations_work_with_only_core_std() -> None:
    assert run(exit_code(BLOCKED + FIELD_DECLARATIONS)) == Ok(0)


@given(TREES)
def test_a_record_encoded_as_toml_decodes_back_equal(tree: Tree) -> None:
    text = value(as_value[toml.Table](tree) >> toml.encode)
    assert (toml.decode(text) >> as_type[Tree]) == Ok(tree)
    assert (as_value[toml.Table](tree) >> toml.encode) == Ok(text)


@given(TREES)
def test_a_record_encoded_as_json_decodes_back_equal(tree: Tree) -> None:
    text = value(as_value[json.Value](tree) >> json.encode)
    assert (json.decode(text) >> as_type[Tree]) == Ok(tree)
    assert (as_value[json.Value](tree) >> json.encode) == Ok(text)


ORDERED: Final = FrozenOrderedDict.of({"b": 1, "a": 2})


def test_a_mapping_is_encoded_in_insertion_order() -> None:
    assert toml.encode(ORDERED) == Ok("b = 1\na = 2\n")
    assert json.encode(ORDERED) == Ok('{"b":1,"a":2}')


def test_a_none_field_is_left_out_of_toml_and_null_in_json() -> None:
    leaf = Tree(name="t", level=1.5, leaves=FrozenList(), counts=ORDERED)
    assert (as_value[toml.Table](leaf) >> toml.encode) == Ok(
        'name = "t"\nlevel = 1.5\nleaves = []\n\n[counts]\nb = 1\na = 2\n'
    )
    assert (as_value[json.Value](leaf) >> json.encode) == Ok(
        '{"$type":"Tree","name":"t","level":1.5,"leaves":[],"counts":{"b":1,"a":2},"owner":null,"child":null}'
    )


def test_a_renamed_field_is_encoded_under_its_wire_key() -> None:
    assert (as_value[toml.Table](Wired(kind_name="a")) >> toml.encode) == Ok(
        'kind-name = "a"\n'
    )
    assert (as_value[json.Value](Wired(kind_name="a")) >> json.encode) == Ok(
        '{"$type":"Wired","kind-name":"a"}'
    )


def test_a_bare_collection_is_encoded_by_its_given_schema() -> None:
    leaves = FrozenList((Leaf(name="a", count=1),))
    assert (
        as_value[json.Value](leaves, schema=FrozenList[Leaf]) >> json.encode
    ) == Ok('[{"$type":"Leaf","name":"a","count":1}]')


@pytest.mark.parametrize("number", FrozenList((float("nan"), inf, -inf)))
def test_json_refuses_to_encode_a_non_json_number(number: float) -> None:
    assert isinstance(json.encode({"level": number}), Err)


def test_toml_encodes_infinity() -> None:
    assert (as_value[toml.Table](Measured(level=inf)) >> toml.encode) == Ok(
        "level = inf\n"
    )


def test_toml_refuses_a_list_at_the_top_level() -> None:
    assert message(
        as_value[toml.Table](FrozenList((1,)), schema=FrozenList[int])
        >> toml.encode
    ) == ("Invalid TOML value in FrozenList")


@pytest.mark.parametrize(
    ("contents", "schema"),
    FrozenList((
        (
            FrozenOrderedDict.of({"a": FrozenList((None,))}),
            FrozenOrderedDict[str, FrozenList[None]],
        ),
        (FrozenOrderedDict.of({1: 2}), FrozenOrderedDict[int, int]),
    )),
)
def test_toml_refuses_what_it_cannot_write(
    contents: object, schema: type[object]
) -> None:
    assert message(
        as_value[toml.Table](contents, schema=schema) >> toml.encode
    ) == ("Invalid TOML value in FrozenOrderedDict")


def test_a_value_unlike_its_schema_is_not_encoded() -> None:
    wrong = FrozenOrderedDict.of({"a": 1})
    assert (
        message(
            as_value[json.Value](wrong, schema=FrozenOrderedDict[str, Leaf])
            >> json.encode
        )
        == "Invalid data for FrozenOrderedDict"
    )
    assert message(
        as_value[toml.Table](wrong, schema=FrozenOrderedDict[str, Leaf])
        >> toml.encode
    ) == ("Invalid data for FrozenOrderedDict")


def test_a_value_of_an_untyped_schema_is_not_encoded() -> None:
    untyped = FrozenOrderedDict.of({"a": 1})
    assert message(
        as_value[json.Value](untyped, schema=dict[str, object]) >> json.encode
    ) == ("The schema for dict allows untyped values")
    assert message(
        as_value[toml.Table](untyped, schema=dict[str, object]) >> toml.encode
    ) == ("The schema for dict allows untyped values")
