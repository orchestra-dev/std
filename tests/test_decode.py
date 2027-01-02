from datetime import UTC, date, datetime, time
from decimal import Decimal
from math import inf
from pathlib import Path
from sys import executable
from typing import (
    Annotated,
    Final,
    Literal,
    TypedDict,
    TypeForm,
    assert_type,
    final,
)
lazy from collections.abc import Callable, Mapping, Sequence

import pytest
from hypothesis import given, strategies
from pydantic import Field, Strict, TypeAdapter

from std.codec import (
    Json,
    JsonValue,
    Recoverable,
    Tags,
    Toml,
    TomlTable,
    TomlValue,
    Utf8,
    decode,
    encode,
    toml,
    validated,
)
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.command import Argv, shown, status_of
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
lazy from std.effect import Effect, Environment

HELPERS: Final = FrozenOrderedDict((
    "PYTHONPATH",
    str(Path(__file__).parent.parent),
))
TABLE: Final = '{"a": 1}'
A_IS_ONE: Final = Ok(FrozenOrderedDict.of({"a": 1}))


class Pair(TypedDict, closed=True):
    a: int
    b: int


class Entry(TypedDict, total=False, extra_items=TomlValue):
    path: Recoverable[str]
    names: Recoverable[Sequence[str]]


class Flags(TypedDict, total=False, extra_items=TomlValue):
    enabled: bool


class Options(TypedDict, total=False, extra_items=TomlValue):
    tool: Flags


class Release(TypedDict, extra_items=TomlValue):
    release: str | date


type ReleaseDay = date
type ReleaseName = Annotated[str, Length(least=4)]


@final
@record
class Milestones:
    planned: ReleaseDay | ReleaseName
    shipped: ReleaseName | ReleaseDay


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


@final
@record
class Impact:
    command: Literal["impact"]
    tags: FrozenList[str] = FrozenList()
    symbols: FrozenList[str] = FrozenList("B", "A")
    counts: FrozenOrderedDict[str, int] = FrozenOrderedDict()
    scores: FrozenOrderedDict[str, int] = FrozenOrderedDict.of({"B": 2, "A": 1})
    seen: FrozenOrderedSet[str] = FrozenOrderedSet("B", "A", "B")
    depth: Literal[1, 2] = 1


@final
@record
class Show:
    command: Literal["show"]
    default: Literal[1] = 1


type Commands = Impact | Show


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
    leaves=strategies.lists(LEAVES).map(FrozenList.of),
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


def test_validation_treats_frozen_collections_as_single_values() -> None:
    rows = FrozenList(FrozenOrderedDict.of({"case": "a"}))
    table = FrozenOrderedDict.of({"fault": rows})
    found = validated(table, Faults)
    _ = assert_type(found, Result[Faults, Malformed])
    expected = FrozenList(Fault(case="a"))
    assert (
        found
        == (Ok(table) >> decode(Faults) > run)
        == Ok(Faults(fault=expected))
    )
    entries = validated(rows, FrozenList[Fault])
    _ = assert_type(entries, Result[FrozenList[Fault], Malformed])
    assert (
        entries == (Ok(rows) >> decode(FrozenList[Fault]) > run) == Ok(expected)
    )


def test_a_synchronous_callback_can_validate_inside_a_running_effect() -> None:
    def receive(table: object) -> Result[Faults, Malformed]:
        return validated(table, Faults)

    data = {"fault": [{"case": "a"}]}
    assert (Ok(data) >> receive > run) == Ok(
        Faults(fault=FrozenList(Fault(case="a")))
    )


def test_validation_preserves_nested_refusals_from_decode() -> None:
    data = {"fault": [{}, {"case": 3, "extra": 1}]}
    found = validated(data, Faults)
    assert found == (Ok(data) >> decode(Faults) > run)
    assert message(found) == (
        "Invalid data for Faults: fault[0].case: missing;"
        " fault[1].case: expected a valid string; fault[1].extra: unknown field"
    )


def test_toml_requires_the_declared_field_type() -> None:
    assert (
        "enabled = true" >> decode(Toml) >> decode(dict[str, bool]) > run
    ) == Ok(FrozenOrderedDict.of({"enabled": True}))
    assert message(
        'enabled = "true"' >> decode(Toml) >> decode(dict[str, bool]) > run
    ) == ("Invalid data for dict: enabled: expected a valid boolean")


def test_toml_keeps_nested_typed_dictionary_fields_strict() -> None:
    codec = Toml(Options)
    assert codec.parse("[tool]\nenabled = true") == Ok(
        Options(tool=Flags(enabled=True))
    )
    for invalid in ("1", '"yes"'):
        assert isinstance(codec.parse(f"[tool]\nenabled = {invalid}"), Err)


def test_toml_syntax_error_reports_location_without_content() -> None:
    found = message(
        "private_value = 1\nprivate_value = 2\n" >> decode(Toml) > run
    )
    assert found == "Invalid TOML at line 2, column 18"


def test_toml_keeps_infinity_and_dates() -> None:
    assert ("limit = inf" >> decode(Toml) > run) == Ok(
        FrozenOrderedDict.of({"limit": inf})
    )
    assert ("on = 2026-12-11" >> decode(Toml) > run) == Ok(
        FrozenOrderedDict.of({"on": date(2026, 12, 11)})
    )


@final
@record
class Batch:
    ids: frozenset[int]
    day: str | date | None = None
    labels: FrozenList[str] = FrozenList()


@final
@record
class Manifest:
    batch: toml.Text[Batch]


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ("", None),
        ("day = 2026-12-20", date(2026, 12, 20)),
        ('day = "2026-12-20"', "2026-12-20"),
    ],
)
def test_toml_arrays_keep_their_field_type_beside_dates(
    field: str,
    expected: date | str | None,
) -> None:
    batch = Batch(ids=frozenset((1, 2)), day=expected)
    for text in (f"ids = [1, 2, 1]\n{field}", f"{field}\nids = [1, 2, 1]"):
        codec = Toml(Batch)
        direct = codec.parse(text)
        assert direct == (text >> decode(codec) > run) == Ok(batch)
        assert (text >> decode(Toml) >> decode(Batch) > run) == direct
        assert type(value(direct).labels) is FrozenList
        wire = value(Json.render({"batch": text}))
        assert Json(Manifest).parse(wire) == Ok(Manifest(batch=batch))


def test_toml_can_read_an_array_of_dates_as_a_set() -> None:
    text = 'days = [2026-12-20, "2026-12-21"]'
    schema = Toml(dict[str, set[date]])
    assert schema.parse(text) == Ok({
        "days": {date(2026, 12, 20), date(2026, 12, 21)}
    })


def test_toml_wire_scalars_keep_their_conversions_beside_native_dates() -> None:
    @final
    @record
    class Invoice:
        file: Path
        amount: Decimal
        due: date | None = None

    for extra, due in (("", None), ("\ndue = 2026-12-20", date(2026, 12, 20))):
        text = f'file = "total"\namount = 2.5{extra}'
        expected = Ok(
            Invoice(file=Path("total"), amount=Decimal("2.5"), due=due)
        )
        assert Toml(Invoice).parse(text) == expected
        rendered = value(Json.render(text))
        assert Json(toml.Text[Invoice]).parse(rendered) == expected


@pytest.mark.parametrize("item", ['"1"', "true", "1.0"])
def test_toml_checks_each_item_before_removing_duplicates(item: str) -> None:
    for extra in ("", "\nday = 2026-12-20"):
        text = f"ids = [1, {item}]{extra}"
        origin = "ids[1]: expected a valid integer"
        failure = Toml(Batch).parse(text)
        assert failure == (text >> decode(Toml(Batch)) > run)
        assert message(failure).endswith(origin)
        wire = value(Json.render({"batch": text}))
        assert message(Json(Manifest).parse(wire)).endswith(f"batch.{origin}")


def test_native_values_cannot_turn_into_wire_arrays_or_text() -> None:
    for data in ({"ids": iter((1,))}, {"ids": [1], "day": b"today"}):
        refusal = validated(data, Batch)
        assert refusal == (Ok(data) >> decode(Batch) > run)
        assert isinstance(refusal, Err)


@pytest.mark.parametrize(
    "schema",
    FrozenList(TomlTable, FrozenOrderedDict[str, TomlValue], Release),
)
@pytest.mark.parametrize("extra", FrozenList("", "\nother = 2026-11-30"))
def test_quoted_toml_values_survive_validation_and_rewriting(
    schema: TypeForm[object],
    extra: str,
) -> None:
    text = (
        'msrv = "1.90"\nrelease = "2026-11-30"'
        f"{extra}\n[custom]\n"
        'time = "12:00:01"\nstamp = "2026-11-30T12:00:01Z"'
    )
    expected = Toml.parse(text)
    codec = Toml(schema)
    parsed = codec.parse(text)
    assert parsed == expected
    assert (text >> decode(Toml) >> decode(schema) > run) == expected
    assert validated(value(expected), schema) == expected
    invoice = value(parsed)
    rendered = value(codec.render(invoice))
    assert codec.parse(rendered) == expected


def test_unquoted_toml_dates_and_times_keep_their_native_types() -> None:
    text = (
        "release = 2026-11-30\nstart = 12:00:01\nstamp = 2026-11-30T12:00:01Z"
    )
    codec = Toml(Release)
    parsed = codec.parse(text)
    assert parsed == Ok({
        "release": date(2026, 11, 30),
        "start": time(12, 0, 1),
        "stamp": datetime(2026, 11, 30, 12, 0, 1, tzinfo=UTC),
    })
    invoice = value(parsed)
    rendered = value(codec.render(invoice))
    assert codec.parse(rendered) == parsed
    assert isinstance(codec.parse("release = 42"), Err)


def test_strings_win_in_either_temporal_union_order() -> None:
    day = "2026-11-30"
    assert Json(Release).parse('{"release": "2026-11-30"}') == Ok({
        "release": day
    })
    assert validated(day, date | str) == Ok(day)
    assert Json(date | str).parse('"2026-11-30"') == Ok(day)
    assert validated("1.90", str | datetime) == Ok("1.90")
    assert validated("12:00:01", time | str) == Ok("12:00:01")


def test_temporal_unions_respect_constraints_and_explicit_order() -> None:
    day = "2026-11-30"
    parsed = Ok(date(2026, 11, 30))
    assert validated(day, date) == parsed
    assert Json(date).parse('"2026-11-30"') == parsed
    assert validated(day, date | Annotated[str, Length(least=5)]) == Ok(day)
    assert validated(day, date | Annotated[str, Length(most=3)]) == parsed
    assert isinstance(
        validated("invalid", date | Annotated[str, Length(most=3)]), Err
    )
    assert (
        validated(day, Annotated[date | str, Field(union_mode="left_to_right")])
        == parsed
    )


def test_reused_type_aliases_keep_dates_and_text_distinct() -> None:
    dates = value(
        Toml(Milestones).parse('planned = "2026-11-30"\nshipped = "2026-12-01"')
    )
    assert (dates.planned, dates.shipped) == ("2026-11-30", "2026-12-01")


@pytest.mark.parametrize(
    "schema", FrozenList(dict[str, object], list[list[object]], int | object)
)
def test_a_schema_that_allows_untyped_values_is_refused(
    schema: TypeForm[object],
) -> None:
    name = getattr(schema, "__name__", "")
    refusal = f"The schema for {name} allows untyped values"
    assert message(TABLE >> decode(Json(schema)) > run) == refusal
    assert (
        message(Ok(FrozenOrderedDict[str, int]()) >> decode(schema) > run)
        == refusal
    )


def test_a_schema_typing_its_added_fields_is_accepted() -> None:
    assert ('{"a": 1, "b": 2}' >> decode(Json(Counted)) > run) == Ok(
        FrozenOrderedDict.of({"a": 1, "b": 2})
    )


def test_a_schema_that_does_not_compile_is_malformed() -> None:
    assert message(
        validated(1, list[Annotated[Left | Right, Field(discriminator="kind")]])
    ).startswith("The schema for list doesn't compile: ")


@pytest.mark.parametrize(
    "schema",
    FrozenList(
        Annotated[str, Field(pattern=r"abc\Z")], Annotated[Literal[2], Strict()]
    ),
    ids=FrozenList("regex", "strict literal"),
)
def test_a_schema_that_fails_to_build_is_malformed(
    schema: TypeForm[object],
) -> None:
    assert message(validated("abc", schema)).startswith("The schema for ")


@pytest.mark.parametrize(
    ("text", "schema", "expected"),
    FrozenList(
        ("2", Literal[2], 2),
        ("true", Literal[True], True),
        ('"a"', Literal[2, "a"], "a"),
    ),
    ids=FrozenList("int", "bool", "mixed"),
)
def test_a_literal_accepts_its_exact_value(
    text: str,
    schema: TypeForm[object],
    expected: object,
) -> None:
    assert (text >> decode(Json(schema)) > run) == Ok(expected)
    assert (Ok(expected) >> decode(schema) > run) == Ok(expected)


@pytest.mark.parametrize(
    ("text", "data", "schema"),
    FrozenList(
        ("2.0", 2.0, Literal[2]),
        ("true", True, Literal[1]),
        ("1", 1, Literal[True]),
        ("1.0", 1.0, Literal[1]),
        ("2.0", 2.0, Literal[2, "a"]),
    ),
    ids=FrozenList("float", "bool", "int for bool", "float one", "mixed"),
)
def test_a_literal_refuses_an_equal_value_of_another_type(
    text: str,
    data: object,
    schema: TypeForm[object],
) -> None:
    assert message(text >> decode(Json) >> decode(schema) > run).startswith(
        "Invalid data for "
    )
    assert message(Ok(data) >> decode(schema) > run).startswith(
        "Invalid data for "
    )


@pytest.mark.parametrize("schema", FrozenList(Literal[1, 2, "a"]))
def test_a_literal_refusal_lists_every_member(schema: TypeForm[object]) -> None:
    assert message("2.0" >> decode(Json) >> decode(schema) > run) == (
        "Invalid data for Literal: expected 1, 2 or 'a'"
    )


def test_a_literal_alias_used_in_two_fields_decodes() -> None:
    decoded = (
        '{"default":"low","overrides":{"k":"high"}}' >> decode(Json(Levels))
        > run
    )
    assert decoded == Ok({"default": "low", "overrides": {"k": "high"}})


def test_a_frozen_record_of_literal_aliases_round_trips() -> None:
    choices = Choices(levels=FrozenList("high", "low"))
    restored = value(
        choices >> encode(Json(Choices)) >> decode(Json(Choices)) > run
    )
    assert restored.levels == choices.levels


def test_a_literal_field_refuses_a_float_from_toml() -> None:
    assert message("two = 2.0" >> decode(Toml) >> decode(Two) > run) == (
        "Invalid data for Two: two: expected 2"
    )
    assert value("two = 2" >> decode(Toml) >> decode(Two) > run).two == 2


def test_a_list_of_literals_refuses_a_float_member() -> None:
    assert message('{"twos": [2.0]}' >> decode(Json) >> decode(Twos) > run) == (
        "Invalid data for Twos: twos[0]: expected 2"
    )
    assert value(
        '{"twos": [2]}' >> decode(Json) >> decode(Twos) > run
    ).twos == (FrozenList(2))


@pytest.mark.parametrize("token", FrozenList("NaN", "Infinity", "-Infinity"))
def test_json_rejects_non_json_number_literals(token: str) -> None:
    assert message(f"[{token}]" >> decode(Json(list[float])) > run) == (
        "Invalid JSON number literal"
    )


def test_json_keeps_non_json_number_literals_inside_strings() -> None:
    source = r'["NaN \"Infinity\"", "-Infinity"]'
    assert value(source >> decode(Json(list[str])) > run) == [
        'NaN "Infinity"',
        "-Infinity",
    ]


def test_json_decodes_strictly_into_any_json_value() -> None:
    assert (
        TABLE >> decode(Json) >> decode(dict[str, JsonValue]) > run
    ) == A_IS_ONE
    assert message(
        '{"a": "1"}' >> decode(Json) >> decode(dict[str, int]) > run
    ) == ("Invalid data for dict: a: expected a valid integer")


def test_a_refusal_names_each_path_and_kind() -> None:
    assert message(
        '{"a": "1", "b": "2"}' >> decode(Json) >> decode(Pair) > run
    ) == (
        "Invalid data for Pair: a: expected a valid integer;"
        " b: expected a valid integer"
    )
    assert message(validated(1, Pair)) == (
        "Invalid data for Pair: expected an object"
    )


def test_a_refusal_names_a_wrong_type_by_its_full_path() -> None:
    [only] = value(
        '[[fault]]\ncase = "a"' >> decode(Toml) >> decode(Faults) > run
    ).fault
    assert only.case == "a"
    assert message(
        '[[fault]]\ncase = "a"\n[[fault]]\ncase = 3\nextra = 1'
        >> decode(Toml)
        >> decode(Faults)
        > run
    ) == (
        "Invalid data for Faults: fault[1].case: expected a valid string;"
        " fault[1].extra: unknown field"
    )


def test_a_missing_field_reads_missing() -> None:
    assert message(TABLE >> decode(Json) >> decode(Pair) > run) == (
        "Invalid data for Pair: b: missing"
    )


def test_a_renamed_field_is_named_by_its_wire_key() -> None:
    assert (
        value('{"wire-key": 1}' >> decode(Json) >> decode(Renamed) > run).wire
        == 1
    )
    assert message(
        '{"wire-key": "1"}' >> decode(Json) >> decode(Renamed) > run
    ) == ("Invalid data for Renamed: wire-key: expected a valid integer")


@pytest.mark.parametrize(
    "schema", FrozenList(Annotated[Pair, Field(strict=True)])
)
def test_an_annotated_schema_is_named_by_its_underlying_type(
    schema: TypeForm[Pair],
) -> None:
    assert message(TABLE >> decode(Json) >> decode(schema) > run) == (
        "Invalid data for Pair: b: missing"
    )


def test_a_refusal_lists_ten_errors_and_counts_the_rest() -> None:
    found = message(
        f'[{'"a", ' * 11}"a"]' >> decode(Json) >> decode(list[int]) > run
    )
    listed = "; ".join(
        f"[{index}]: expected a valid integer" for index in range(10)
    )
    assert found == f"Invalid data for list: {listed}; and 2 more"


def surrounded(text: str) -> str:
    return f"q{text}q"


@given(strategies.text(alphabet="xyz", min_size=1).map(surrounded))
def test_a_refusal_quotes_no_value_from_the_input(text: str) -> None:
    refusal = message(
        Ok({
            "fault": [{"case": 1}, {"case": text, text: text}],
            "a": text,
        })
        >> decode(Faults)
        > run
    )
    assert text not in refusal.replace(f"fault[1].{text}: unknown field", "")


def test_a_recoverable_field_reads_as_none_when_invalid() -> None:
    assert (
        'path = 1\nnames = ["a"]\nother = 2' >> decode(Toml(Entry)) > run
    ) == Ok(FrozenOrderedDict.of({"path": None, "names": ["a"], "other": 2}))
    assert ('path = "a.py"' >> decode(Toml(Entry)) > run) == Ok(
        FrozenOrderedDict.of({"path": "a.py"})
    )


def test_a_malformed_value_names_its_origin() -> None:
    assert Malformed(message="Invalid JSON").at("a.json") == Malformed(
        message="a.json: Invalid JSON"
    )


def test_a_record_rejects_an_undeclared_key() -> None:
    assert message(
        '{"name": "a", "extra": 1}' >> decode(Json) >> decode(Owner) > run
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

    data = '{"name": "a", "extra": 1}'
    assert message(data >> decode(Json) >> decode(Defaults) > run) == (
        "Invalid data for Defaults: extra: unknown field"
    )
    assert message(data >> decode(Json) >> decode(Explicit) > run) == (
        "Invalid data for Explicit: extra: unknown field"
    )


def test_a_report_reads_only_its_declared_fields() -> None:
    @final
    @keyed(camel)
    @record(unknown="ignore")
    class Finding:
        rule_id: str

    @final
    @record(unknown="ignore")
    @keyed(kebab)
    class Report:
        main_finding: Finding
        owner: Owner

    report = '{"main-finding": {"ruleId": "a", "line": 3}, "owner": {"name": "b"}, "version": 1}'
    read = raised(Ok(report) >> decode(Json) >> decode(Report) > run)
    assert (read.main_finding.rule_id, read.owner) == ("a", Owner(name="b"))
    assert not hasattr(read, "version")
    assert not hasattr(read.main_finding, "line")
    assert (read >> encode(Json(Report, tags=Tags.OMITTED)) > run) == Ok(
        '{"main-finding":{"ruleId":"a"},"owner":{"name":"b"}}'
    )
    missing = '{"main-finding": {"line": 3}, "owner": {"name": "b"}}'
    assert message(missing >> decode(Json(Report)) > run) == (
        "Invalid JSON for Report: main-finding.ruleId: missing"
    )
    bad_fields = (
        '{"main-finding": {"ruleId": 3}, "owner": {"name": "b", "typo": 1}}'
    )
    assert message(bad_fields >> decode(Json) >> decode(Report) > run) == (
        "Invalid data for Report: main-finding.ruleId: expected a valid string"
        "; owner.typo: unknown field"
    )


def test_a_record_accepts_its_declared_keys() -> None:
    assert ('{"name": "a"}' >> decode(Json(Owner)) > run) == Ok(Owner(name="a"))


BUILT: Final = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)


def test_json_toml_and_a_mapping_decode_the_same_record() -> None:
    expected = Ok(Tool(version=1, owner=Owner(name="a"), built=BUILT))
    assert (
        '{"version": 1, "owner": {"name": "a"}, "built": "2026-12-11T09:30Z"}'
        >> decode(Json(Tool))
        > run
    ) == expected
    assert (
        'version = 1\nowner = { name = "a" }\nbuilt = 2026-12-11T09:30:00Z'
        >> decode(Toml(Tool))
        > run
    ) == expected
    tool = value(
        Ok({"version": 1, "owner": {"name": "a"}, "built": BUILT})
        >> decode(Tool)
        > run
    )
    assert Ok(tool) == expected
    assert (tool.version, tool.owner.name, tool.built) == (1, "a", BUILT)


def test_a_mapping_decodes_into_a_record_strictly() -> None:
    assert message(
        Ok({"version": "1", "owner": {"name": "a"}, "built": BUILT})
        >> decode(Tool)
        > run
    ) == ("Invalid data for Tool: version: expected a valid integer")


def test_data_that_does_not_serialise_is_malformed() -> None:
    assert message(Ok({"a": object()}) >> decode(dict[str, int]) > run) == (
        "Invalid data for dict: a: expected a valid integer"
    )


def test_a_frozen_mapping_validates_as_a_mapping() -> None:
    assert (
        Ok(FrozenOrderedDict.of({"a": 1})) >> decode(Mapping[str, int]) > run
    ) == A_IS_ONE


def test_a_frozen_list_field_decodes_from_toml_and_json() -> None:
    expected = Ok(Scores(points=FrozenList(1, 2)))
    from_toml = "points = [1, 2]" >> decode(Toml(Scores)) > run
    from_json = '{"points": [1, 2]}' >> decode(Json(Scores)) > run
    assert (from_toml, from_json) == (expected, expected)
    assert (
        type(value(from_toml).points)
        is type(value(from_json).points)
        is FrozenList
    )


@pytest.mark.parametrize("schema", FrozenList(Impact, Commands))
def test_omitted_and_supplied_fields_keep_the_same_frozen_types(
    schema: TypeForm[Commands],
) -> None:
    direct = Impact(command="impact")
    omitted = {"command": "impact"}
    supplied = {
        "command": "impact",
        "tags": [],
        "symbols": ["B", "A"],
        "counts": {},
        "scores": {"B": 2, "A": 1},
        "seen": ["B", "A", "B"],
        "depth": 1,
    }
    for result in (
        validated(omitted, schema),
        validated(supplied, schema),
        Ok(omitted) >> decode(schema) > run,
        Json(schema).parse('{"command":"impact"}'),
        Toml(schema).parse('command = "impact"'),
    ):
        found = value(result)
        assert isinstance(found, Impact)
        assert found == direct
        assert type(found.tags) is type(found.symbols) is FrozenList
        assert type(found.counts) is type(found.scores) is FrozenOrderedDict
        assert type(found.seen) is FrozenOrderedSet
        assert tuple(found.scores) == tuple(found.seen) == ("B", "A")
        assert hash(found) == hash(direct)


@pytest.mark.parametrize("schema", FrozenList(Impact, Commands))
def test_supplied_fields_still_obey_their_declared_schema(
    schema: TypeForm[Commands],
) -> None:
    command = {"command": "impact"}
    for invalid in (
        {"tags": [3]},
        {"counts": {"A": "1"}},
        {"depth": 3},
        {"depth": True},
    ):
        assert isinstance(validated(command | invalid, schema), Err)
    changed = value(validated(command | {"tags": ["hot"], "depth": 2}, schema))
    assert isinstance(changed, Impact)
    assert changed.tags == FrozenList("hot")
    assert (changed.command, changed.depth) == ("impact", 2)


def test_a_field_named_default_still_checks_exact_literals() -> None:
    shown = value(validated({"command": "show"}, Commands))
    assert isinstance(shown, Show)
    assert (shown.command, shown.default) == ("show", 1)
    assert isinstance(
        validated({"command": "show", "default": True}, Commands), Err
    )


def test_default_mappings_that_resemble_schemas_remain_data() -> None:
    @final
    @record
    class Settings:
        default: FrozenOrderedDict[str, str] = FrozenOrderedDict.of({
            "type": "any"
        })
        labels: FrozenOrderedDict[str, str] = FrozenOrderedDict.of({
            "type": "date"
        })

    settings = value(validated({}, Settings))
    assert settings == Settings()
    assert settings.default.get("type") == "any"
    assert settings.labels.get("type") == "date"
    assert isinstance(validated({"default": {"type": 3}}, Settings), Err)


def test_json_bytes_decode_as_their_text() -> None:
    text = '{"name": "å"}'
    expected = Ok(Owner(name="å"))
    assert (
        (text >> encode(Utf8) >> decode(Utf8) >> decode(Json(Owner)) > run)
        == (text >> decode(Json(Owner)) > run)
        == expected
    )


@pytest.mark.parametrize(
    ("text", "refusal"),
    [
        (
            "[",
            "Invalid JSON for Value: invalid JSON: Expecting value: line 1 column 2 (char 1)",
        ),
        ('"2"', "Invalid JSON for int: expected a valid integer"),
        ("NaN", "Invalid JSON number literal"),
        ("Infinity", "Invalid JSON number literal"),
        ("-Infinity", "Invalid JSON number literal"),
    ],
)
def test_json_bytes_keep_text_diagnostics(text: str, refusal: str) -> None:
    assert (
        message(text >> encode(Utf8) >> decode(Utf8) >> decode(Json(int)) > run)
        == message(text >> decode(Json(int)) > run)
        == refusal
    )


def test_json_bytes_report_invalid_utf8_before_json_or_schema_errors() -> None:
    source = b'[NaN, "\xc3\xa5\xff"]'
    found = source >> decode(Utf8) >> decode(Json(object)) > run
    assert isinstance(found, Err)
    assert found.error.at("tool stdout").message == (
        "tool stdout: Invalid UTF-8 at byte 9"
    )


def test_toml_bytes_decode_as_their_text() -> None:
    text = '[[fault]]\ncase = "\u00e5"'
    assert (
        text >> encode(Utf8) >> decode(Utf8) >> decode(Toml(Faults)) > run
    ) == (text >> decode(Toml(Faults)) > run)


def test_toml_bytes_that_are_not_utf8_name_the_byte_only() -> None:
    assert message(
        b'case = "\xff\xfe"' >> decode(Utf8) >> decode(Toml(Fault)) > run
    ) == ("Invalid UTF-8 at byte 8")


def test_a_constrained_core_record_decodes_by_its_wire_keys() -> None:
    assert ('kind-name = "ab"' >> decode(Toml(Case)) > run) == Ok(
        Case(kind_name="ab")
    )


def test_a_constraint_accepts_the_values_at_its_bounds() -> None:
    decoded = value(
        'kind-name = "abc"\nhits = [1, 2]\nlevel = 9' >> decode(Toml(Case))
        > run
    )
    assert (decoded.kind_name, decoded.hits, decoded.level) == (
        "abc",
        FrozenList(1, 2),
        9,
    )


def test_a_renamed_record_refuses_its_python_names() -> None:
    assert message(
        'kind_name = "ab"' >> decode(Toml) >> decode(Case) > run
    ) == ("Invalid data for Case: kind-name: missing; kind_name: unknown field")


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
    text: str,
    refused: str,
) -> None:
    assert message(text >> decode(Toml) >> decode(Case) > run) == (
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
    first: Length,
    second: Length,
) -> None:
    @final
    @record
    class Bounded:
        text: Annotated[str, first, second]
        items: Annotated[FrozenList[int], first, second]

    assert (
        '{"text":"ab","items":[1,2,3]}' >> decode(Json(Bounded)) > run
    ) == Ok(Bounded(text="ab", items=FrozenList(1, 2, 3)))
    assert isinstance(
        ('{"text":"a","items":[1,2]}' >> decode(Json(Bounded)) > run), Err
    )
    assert isinstance(
        ('{"text":"ab","items":[1,2,3,4]}' >> decode(Json(Bounded)) > run),
        Err,
    )


def test_contradictory_lengths_admit_no_value() -> None:
    @final
    @record
    class Bounded:
        text: Annotated[str, Length(least=2), Length(most=1)]

    assert isinstance(('{"text":"a"}' >> decode(Json(Bounded)) > run), Err)
    assert isinstance(('{"text":"ab"}' >> decode(Json(Bounded)) > run), Err)


type PairOfIds = Annotated[FrozenOrderedSet[int], Length(least=2, most=2)]


@final
@record
class Selection:
    ids: PairOfIds


def test_length_counts_distinct_items_only_for_sets() -> None:
    single = Json(Annotated[FrozenOrderedSet[int], Length(most=1)])
    for text, expected in (("[]", ()), ("[1,1]", (1,))):
        ids = value(single.parse(text))
        assert tuple(ids) == expected
        rendered = value(single.render(ids))
        assert single.parse(rendered) == Ok(ids)
        assert isinstance(Json(PairOfIds).parse(text), Err)
    repeated = Json(Annotated[FrozenList[int], Length(least=2)])
    assert repeated.parse("[1,1]") == Ok(FrozenList(1, 1))


def test_separate_length_bounds_both_count_distinct_items() -> None:
    codec = Json(
        Annotated[FrozenOrderedSet[int], Length(least=2), Length(most=2)]
    )
    assert isinstance(codec.parse("[1,1]"), Err)
    ids = value(codec.parse("[2,1,2]"))
    assert tuple(ids) == (2, 1)
    rendered = value(codec.render(ids))
    assert codec.parse(rendered) == Ok(ids)
    assert isinstance(codec.parse("[1,2,3]"), Err)


def test_set_length_preserves_item_diagnostics_and_first_seen_order() -> None:
    codec = Json(Selection)
    found = value(codec.parse('{"ids":[2,1,2]}'))
    assert tuple(found.ids) == (2, 1)
    rendered = value(codec.render(found))
    assert codec.parse(rendered) == Ok(found)
    assert validated({"ids": [2, 1, 2]}, Selection) == Ok(found)
    assert Toml(Selection).parse("ids = [2,1,2]") == Ok(found)
    for items in ([1, 1], [1, 2, 3]):
        assert "ids:" in message(validated({"ids": items}, Selection))
    assert "ids[1]:" in message(codec.parse('{"ids":[2,"bad"]}'))


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (Range(least=2, most=6), Range(least=0, most=4)),
        (Range(least=0, most=4), Range(least=2, most=6)),
    ],
)
def test_repeated_ranges_intersect(first: Range, second: Range) -> None:
    bounded = Json(Annotated[int, first, second])
    assert bounded.parse("2") == Ok(2)
    assert bounded.parse("4") == Ok(4)
    assert isinstance(bounded.parse("1"), Err)
    assert isinstance(bounded.parse("5"), Err)


def test_contradictory_ranges_admit_no_value() -> None:
    bounded = Json(Annotated[float, Range(least=1.5), Range(most=1.25)])
    assert isinstance(bounded.parse("1.5"), Err)
    assert isinstance(bounded.parse("1.25"), Err)


type StartingWithZ = Annotated[str, Pattern(regex="^z")]


@final
@record
class Identifier:
    name: Annotated[StartingWithZ, Pattern(regex="a$"), Length(most=3)]
    prefix: StartingWithZ


def test_pattern_on_an_alias_keeps_both_rules_local_to_the_field() -> None:
    for name in ("a", "z", "zebra"):
        data = {"name": name, "prefix": "z"}
        assert "name:" in message(validated(data, Identifier))
        rendered = value(Json.render(data))
        assert "name:" in message(Json(Identifier).parse(rendered))
    accepted = {"name": "za", "prefix": "z"}
    rendered = value(Json.render(accepted))
    assert (
        validated(accepted, Identifier)
        == Json(Identifier).parse(rendered)
        == Ok(Identifier(name="za", prefix="z"))
    )


@pytest.mark.parametrize(("first", "second"), [("^z", "a$"), ("a$", "^z")])
def test_repeated_patterns_both_apply(first: str, second: str) -> None:
    codec = Json(Annotated[str, Pattern(regex=first), Pattern(regex=second)])
    assert isinstance(codec.parse('"a"'), Err)
    assert isinstance(codec.parse('"z"'), Err)
    assert codec.parse('"za"') == Ok("za")


type DayName = Annotated[str, Pattern(regex="^2026"), Pattern(regex="01$")]


def test_a_temporal_union_prefers_text_when_it_matches_every_pattern() -> None:
    assert validated("2026-11-01", date | DayName) == Ok("2026-11-01")
    assert validated("2026-11-02", date | DayName) == Ok(date(2026, 11, 2))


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
        "function": {"type": "no-info", "function": FrozenList.of},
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

    assert message('{"count": 1}' >> decode(Json(Miscounted)) > run).startswith(
        "The schema for Miscounted doesn't compile: "
    )


def test_keyed_preserves_strict_records_in_either_decorator_order() -> None:
    @final
    @record
    @keyed(kebab)
    class Renamed:
        kind_name: str

    valid = '{"kind-name": "a"}'
    assert (valid >> decode(Json(Wired)) > run) == Ok(Wired(kind_name="a"))
    assert (valid >> decode(Json(Renamed)) > run) == Ok(Renamed(kind_name="a"))
    extra = '{"kind-name": "a", "extra": 1}'
    assert message(extra >> decode(Json) >> decode(Wired) > run) == (
        "Invalid data for Wired: extra: unknown field"
    )
    assert message(extra >> decode(Json) >> decode(Renamed) > run) == (
        "Invalid data for Renamed: extra: unknown field"
    )


@pytest.mark.parametrize(
    ("convert", "wire"),
    [(kebab, "kind-name"), (camel, "kindName"), (pascal, "KindName")],
)
def test_a_case_converter_renames_a_python_name(
    convert: Callable[[str], str],
    wire: str,
) -> None:
    assert convert("kind_name") == wire


def test_a_renaming_map_renames_only_the_fields_it_lists() -> None:
    @final
    @keyed({"kind_name": "kind"})
    @record
    class Listed:
        kind_name: str
        level: int

    assert ('{"kind": "a", "level": 1}' >> decode(Json(Listed)) > run) == Ok(
        Listed(kind_name="a", level=1)
    )


BLOCKED: Final = "import sys\nsys.modules['yaml'] = None\nsys.modules['google.protobuf'] = None\nsys.modules['pydantic'] = None\nsys.modules['pydantic_core'] = None\n"
CORE: Final = (
    "collections result record schema schedule effect stream runtime"
    " telemetry files command"
)
DECODING: Final = (
    "try:\n"
    "    from std.codec import decode\n"
    "    from std.runtime import run\n"
    "    1 >> decode(int) > run\n"
    "except ImportError:\n"
    "    sys.exit(0)\n"
    "sys.exit(1)\n"
)


def exit_code(script: str) -> Effect[int, OSError, Environment]:
    launched = Argv.of(executable, "-c", script) >> shown(env_add=HELPERS)
    return launched >> status_of


def test_only_record_conversion_needs_pydantic() -> None:
    core = "".join(f"import std.{name}\n" for name in CORE.split())
    assert (exit_code(BLOCKED + core) > run) == Ok(0)
    assert (exit_code(BLOCKED + DECODING) > run) == Ok(0)


FIELD_DECLARATIONS: Final = (
    "from typing import get_type_hints\n"
    "from tests.codec_records import Edit, Entry, Reference, TomlEntry\n"
    "from std.schema import TextForm\n"
    "from std.codec import Json, Toml, Yaml, decode, encode, json, toml\n"
    "assert 'std.stream' not in sys.modules\n"
    "validation = decode(Entry)\n"
    "yaml_step = decode(Yaml(Entry))\n"
    "document = decode(Json(Entry))\n"
    "pipeline = decode(Json) >> validation >> encode(Toml(Entry))\n"
    "from std.result import Ok\n"
    "from std.runtime import run\n"
    "data = Ok({'x': 1})\n"
    "assert (data >> encode(Json) >> decode(Json) > run) == data\n"
    "assert (data >> encode(Toml) >> decode(Toml) > run) == data\n"
    "assert get_type_hints(Entry, include_extras=True)['edit'] == json.Text[Edit]\n"
    "assert get_type_hints(TomlEntry, include_extras=True)['edit'] == toml.Text[Edit]\n"
    "assert get_type_hints(Edit, include_extras=True)['source'] == TextForm[Reference]\n"
    "assert 'std.codec._model' not in sys.modules\n"
)


def test_codec_field_declarations_work_with_only_core_std() -> None:
    assert (exit_code(BLOCKED + FIELD_DECLARATIONS) > run) == Ok(0)


@given(TREES)
def test_a_record_encoded_as_toml_decodes_back_equal(tree: Tree) -> None:
    text = value(tree >> encode(Toml(Tree)) > run)
    assert (text >> decode(Toml(Tree)) > run) == Ok(tree)
    assert (tree >> encode(Toml(Tree)) > run) == Ok(text)


@given(TREES)
def test_a_record_encoded_as_json_decodes_back_equal(tree: Tree) -> None:
    text = value(tree >> encode(Json(Tree)) > run)
    assert (text >> decode(Json(Tree)) > run) == Ok(tree)
    assert (tree >> encode(Json(Tree)) > run) == Ok(text)


ORDERED: Final = FrozenOrderedDict.of({"b": 1, "a": 2})


def test_a_mapping_is_encoded_in_insertion_order() -> None:
    assert (Ok(ORDERED) >> encode(Toml) > run) == Ok("b = 1\na = 2\n")
    assert (Ok(ORDERED) >> encode(Json) > run) == Ok('{"b":1,"a":2}')


def test_a_none_field_is_left_out_of_toml_and_null_in_json() -> None:
    tree = Tree(name="t", level=1.5, leaves=FrozenList(), counts=ORDERED)
    assert (tree >> encode(Toml(Tree)) > run) == Ok(
        'name = "t"\nlevel = 1.5\nleaves = []\n\n[counts]\nb = 1\na = 2\n'
    )
    assert (tree >> encode(Json(Tree)) > run) == Ok(
        '{"$type":"Tree","name":"t","level":1.5,"leaves":[],"counts":{"b":1,"a":2},"owner":null,"child":null}'
    )


def test_a_renamed_field_is_encoded_under_its_wire_key() -> None:
    assert (Wired(kind_name="a") >> encode(Toml(Wired)) > run) == Ok(
        'kind-name = "a"\n'
    )
    assert (Wired(kind_name="a") >> encode(Json(Wired)) > run) == Ok(
        '{"$type":"Wired","kind-name":"a"}'
    )


def test_a_bare_collection_is_encoded_by_its_given_schema() -> None:
    leaves = FrozenList(Leaf(name="a", count=1))
    assert (Ok(leaves) >> encode(Json(FrozenList[Leaf])) > run) == Ok(
        '[{"$type":"Leaf","name":"a","count":1}]'
    )


@pytest.mark.parametrize("number", FrozenList(float("nan"), inf, -inf))
def test_json_refuses_to_encode_a_non_json_number(number: float) -> None:
    assert isinstance((Ok({"level": number}) >> encode(Json) > run), Err)


def test_toml_encodes_infinity() -> None:
    assert (Measured(level=inf) >> encode(Toml(Measured)) > run) == Ok(
        "level = inf\n"
    )


def test_toml_refuses_a_list_at_the_top_level() -> None:
    assert message(
        Ok(FrozenList(1)) >> encode(Toml(FrozenList[int])) > run
    ) == ("Invalid TOML value in FrozenList")


@pytest.mark.parametrize(
    ("contents", "schema"),
    FrozenList(
        (
            FrozenOrderedDict.of({"a": FrozenList(None)}),
            FrozenOrderedDict[str, FrozenList[None]],
        ),
        (FrozenOrderedDict.of({1: 2}), FrozenOrderedDict[int, int]),
    ),
)
def test_toml_refuses_what_it_cannot_write(
    contents: object,
    schema: TypeForm[object],
) -> None:
    assert message(Ok(contents) >> encode(Toml(schema)) > run) == (
        "Invalid TOML value in FrozenOrderedDict"
    )


@pytest.mark.parametrize("schema", FrozenList(FrozenOrderedDict[str, Leaf]))
def test_a_value_unlike_its_schema_is_not_encoded(
    schema: TypeForm[object],
) -> None:
    wrong = FrozenOrderedDict.of({"a": 1})
    assert (
        message(Ok(wrong) >> encode(Json(schema)) > run)
        == "Invalid data for FrozenOrderedDict"
    )
    assert message(Ok(wrong) >> encode(Toml(schema)) > run) == (
        "Invalid data for FrozenOrderedDict"
    )


def test_a_value_of_an_untyped_schema_is_not_encoded() -> None:
    data = Ok[dict[str, object]]({"a": 1})
    assert message(data >> encode(Json(dict[str, object])) > run) == (
        "The schema for dict allows untyped values"
    )
    assert message(data >> encode(Toml(dict[str, object])) > run) == (
        "The schema for dict allows untyped values"
    )
