from datetime import UTC, datetime
from math import isnan, nan
from typing import Annotated, Final, Literal, assert_type, final
lazy from collections.abc import Mapping

from hypothesis import example, given, strategies

from std.codec import (
    Document,
    Json,
    JsonValue,
    Toml,
    TomlTable,
    TomlValue,
    Utf8,
    decode,
    encode,
    json,
    toml,
)
from std.collections import FrozenList, FrozenOrderedDict
from std.record import record
from std.result import Err, Ok, Result
from std.schema import Length, Malformed
from std.stream import PipelineStep
from tests.codec_records import (
    Created,
    Deleted,
    Edit,
    EmbeddedEvent,
    Entry,
    Event,
    EventEntry,
    Ready,
    Reference,
    StatusEntry,
    TomlEntry,
    Waiting,
)

REFERENCE: Final = Reference(module="billing.py", symbol="total")
ENTRY: Final = Entry(edit=Edit(source=REFERENCE))


def test_format_descriptions_retain_their_parsed_value_types() -> None:
    _ = assert_type(Json(Entry), Document[Entry, JsonValue])
    _ = assert_type(Toml(Entry), Document[Entry, TomlTable])
    _ = assert_type(
        decode(Event), PipelineStep[object, Result[Event, Malformed]]
    )
    _ = assert_type(decode(Utf8), PipelineStep[bytes, Result[str, Malformed]])
    _ = assert_type(encode(Utf8), PipelineStep[str, Result[bytes, Malformed]])


def test_the_decoder_only_parses_a_string_when_a_format_is_selected() -> None:
    text = Ok('{"id":3}')
    assert isinstance(text >> decode(Created), Err)
    assert (
        (text >> decode(Json) >> decode(Created))
        == (text >> decode(Json(Created)))
        == Ok(Created(id=3))
    )


def test_utf8_refusals_locate_bytes_on_input_and_characters_on_output() -> None:
    assert decode(Utf8)(b"\xc3\xa5\xff") == Err(
        Malformed(message="Invalid UTF-8 at byte 2")
    )
    assert encode(Utf8)("å\ud800") == Err(
        Malformed(message="Invalid UTF-8 at character 1")
    )


def test_the_codec_composes_with_byte_and_text_inputs() -> None:
    raw = b'{"edit":"{\\"source\\":\\"billing.py::total\\"}"}'
    decoded = Ok(raw) >> decode(Utf8) >> decode(Json(Entry))
    _ = assert_type(decoded, Result[Entry, Malformed])
    _ = assert_type(ENTRY.edit.source, Reference)
    assert decoded == Ok(ENTRY)


def test_a_record_with_embedded_text_round_trips() -> None:
    encoded = encode(Json(Entry, preserve_type=False))(ENTRY)
    assert encoded == Ok(
        '{"edit":"{\\"source\\":\\"billing.py::total\\",\\"target\\":null}"}'
    )
    assert (encoded >> decode(Json(Entry))) == Ok(ENTRY)


def test_malformed_embedded_json_has_its_field_path() -> None:
    failure = decode(Entry)({"edit": "{"})
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_invalid_text_form_has_its_nested_field_path() -> None:
    failure = decode(Entry)({"edit": '{"source":"billing.py"}'})
    assert isinstance(failure, Err)
    assert "edit.source:" in failure.error.message
    assert "::" in failure.error.message


def test_text_form_requires_a_string() -> None:
    failure = decode(Edit)({"source": 12})
    assert isinstance(failure, Err)
    assert "source:" in failure.error.message


type EmbeddedJson = json.Text[JsonValue]


def test_generic_embedded_json_uses_the_same_parser() -> None:
    raw = '{"data":[1, true, null]}'
    assert decode(EmbeddedJson)(raw) == decode(Json)(raw)
    assert decode(Json)('"[1,2]"') == Ok("[1,2]")


def test_standalone_record_identity_is_resolved_in_the_requested_union() -> (
    None
):
    deleted = Deleted(id=1)
    encoded = encode(Json(Deleted))(deleted)
    assert encoded == Ok('{"$type":"Deleted","id":1}')
    decoded = encoded >> decode(Json(Event))
    _ = assert_type(decoded, Result[Event, Malformed])
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value, Deleted)
    assert decoded.value.id == deleted.id


def test_nested_record_identity_survives_round_trip() -> None:
    entry = EventEntry(event=Created(id=1))
    decoded = Ok(entry) >> encode(Json(EventEntry)) >> decode(Json(EventEntry))
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.event, Created)
    assert decoded.value.event.id == 1


def test_untagged_ambiguous_record_is_refused_in_either_union_order() -> None:
    encoded = encode(Json(Deleted, preserve_type=False))(Deleted(id=1))
    assert encoded == Ok('{"id":1}')
    value = encoded >> decode(Json)
    assert (value >> decode(Deleted)) == Ok(Deleted(id=1))
    first = value >> decode(Event)
    second = value >> decode(Deleted | Created)
    assert isinstance(first, Err)
    assert "ambiguous" in first.error.message
    assert isinstance(second, Err)
    assert "ambiguous" in second.error.message


def test_ambiguous_record_is_refused_even_with_scalar_union_members() -> None:
    decoder = decode(Created | Deleted | int | None)
    found = decoder({"id": 1})
    assert isinstance(found, Err)
    assert "ambiguous" in found.error.message
    assert decoder(1) == Ok(1)
    assert decoder(None) == Ok(None)


def test_a_union_uses_its_existing_literal_discriminator() -> None:
    entry = StatusEntry(status=Waiting(id=1, kind="waiting"))
    encoded = encode(Json(StatusEntry))(entry)
    assert encoded == Ok(
        '{"$type":"StatusEntry","status":{"id":1,"kind":"waiting"}}'
    )
    decoded = encoded >> decode(Json(StatusEntry))
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.status, Waiting)
    assert decoded.value.status.id == 1
    ready = decode(StatusEntry)({"status": {"id": 2, "kind": "ready"}})
    assert isinstance(ready, Ok)
    assert isinstance(ready.value.status, Ready)
    assert ready.value.status.id == 2


def test_native_timestamp_requires_its_own_type() -> None:
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    assert decode(datetime)(timestamp) == Ok(timestamp)
    assert isinstance(decode(str)(timestamp), Err)


def test_frozen_mapping_obeys_the_json_mapping_contract() -> None:
    assert decode(Mapping[str, int])(FrozenOrderedDict.of({"count": 1})) == Ok({
        "count": 1
    })


def test_literals_preserve_exact_types() -> None:
    boolean = True
    assert isinstance(decode(Literal[1])(boolean), Err)
    assert isinstance(decode(Literal[1])(1.0), Err)


def test_toml_reads_and_writes_through_the_codec() -> None:
    wire = encode(Toml(Created))(Created(id=1))
    assert wire == Ok("id = 1\n")
    assert decode(Toml(Created))("id = 1\n") == Ok(Created(id=1))


def test_text_form_round_trips_through_toml() -> None:
    sample = 'source = "billing.py::total"\n'
    assert encode(Toml(Edit))(Edit(source=REFERENCE)) == Ok(sample)
    assert decode(Toml(Edit))(sample) == Ok(Edit(source=REFERENCE))


def test_record_union_round_trips_through_toml() -> None:
    entry = EventEntry(event=Deleted(id=1))
    encoded = encode(Toml(EventEntry))(entry)
    assert isinstance(encoded, Ok)
    assert (encoded >> decode(Toml(EventEntry))) == Ok(entry)


def test_embedded_record_union_round_trips_through_toml() -> None:
    entry = EmbeddedEvent(event=Deleted(id=1))
    encoded = encode(Toml(EmbeddedEvent))(entry)
    assert isinstance(encoded, Ok)
    decoded = encoded >> decode(Toml(EmbeddedEvent))
    assert isinstance(decoded, Ok)
    assert decoded.value.event == Deleted(id=1)


def test_toml_text_is_a_typed_field_in_a_json_document() -> None:
    original = TomlEntry(edit=Edit(source=REFERENCE))
    wire = encode(Json(TomlEntry))(original)
    _ = assert_type(wire, Result[str, Malformed])
    parsed = wire >> decode(Json)
    _ = assert_type(parsed, Result[JsonValue, Malformed])
    decoded = parsed >> decode(TomlEntry)
    assert decoded == Ok(original)
    assert isinstance(decoded, Ok)
    _ = assert_type(decoded.value.edit, Edit)


def test_invalid_toml_text_reports_its_field_path() -> None:
    failure = decode(TomlEntry)({"edit": "source = ["})
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_raw_json_pair_preserves_a_document_value() -> None:
    document = FrozenOrderedDict.of({"ids": FrozenList((1, 2))})
    wire = encode(Json)(document)
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> decode(Json)
    _ = assert_type(decoded, Result[JsonValue, Malformed])
    assert decoded == Ok({"ids": [1, 2]})


def test_raw_toml_pair_preserves_a_table_with_native_dates() -> None:
    date = datetime(2026, 1, 1, tzinfo=UTC)
    table = FrozenOrderedDict.of({"created": date})
    wire = encode(Toml)(table)
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> decode(Toml)
    _ = assert_type(decoded, Result[TomlTable, Malformed])
    assert decoded == Ok(table)


def test_inline_constraints_apply_after_decoding_embedded_json() -> None:
    @final
    @record
    class Inline:
        value: json.Text[Annotated[str, Length(least=5)]]

    failure = decode(Inline)({"value": '"ab"'})
    assert isinstance(failure, Err)
    assert "value:" in failure.error.message
    assert "at least 5" in failure.error.message
    assert decode(Inline)({"value": '"abcde"'}) == Ok(Inline(value="abcde"))


def test_toml_refuses_a_null_field_that_omission_would_change() -> None:
    @final
    @record
    class Row:
        name: str | None = "unnamed"

    assert isinstance(encode(Toml(Row))(Row(name=None)), Err)
    assert encode(Toml(Row))(Row(name="named")) == Ok('name = "named"\n')


def _json_children(
    items: strategies.SearchStrategy[JsonValue], /
) -> strategies.SearchStrategy[JsonValue]:
    return strategies.lists(items, max_size=4) | strategies.dictionaries(
        TEXT, items, max_size=4
    )


def _toml_children(
    items: strategies.SearchStrategy[TomlValue], /
) -> strategies.SearchStrategy[TomlValue]:
    return strategies.lists(items, max_size=4) | strategies.dictionaries(
        TEXT, items, max_size=4
    )


TEXT: Final = strategies.text(
    strategies.characters(exclude_categories=("Cs",)), max_size=24
)
JSON_SCALARS: Final[strategies.SearchStrategy[JsonValue]] = (
    strategies.none()
    | strategies.booleans()
    | strategies.integers()
    | strategies.floats(allow_nan=False, allow_infinity=False)
    | TEXT
)
TOML_SCALARS: Final[strategies.SearchStrategy[TomlValue]] = (
    strategies.booleans()
    | strategies.integers(min_value=-(2**63), max_value=2**63 - 1)
    | strategies.floats(allow_nan=False)
    | TEXT
    | strategies.dates()
    | strategies.times()
    | strategies.datetimes()
    | strategies.datetimes(timezones=strategies.just(UTC))
)
JSON_DOCUMENTS: Final = strategies.recursive(
    JSON_SCALARS, _json_children, max_leaves=24
)
TOML_DOCUMENTS: Final = strategies.dictionaries(
    TEXT,
    strategies.recursive(TOML_SCALARS, _toml_children, max_leaves=24),
    max_size=5,
)


@given(JSON_DOCUMENTS)
def test_json_pair_round_trips_and_normalizes_spacing(
    original: JsonValue,
) -> None:
    encoded = encode(Json)(original)
    assert isinstance(encoded, Ok)
    decoded = decode(Json)(f"  \n{encoded.value}\t ")
    assert decoded == Ok(original)
    assert decoded >> encode(Json) == encoded


@given(TOML_DOCUMENTS)
def test_toml_pair_round_trips_and_normalizes_comments(
    original: TomlTable,
) -> None:
    encoded = encode(Toml)(original)
    assert isinstance(encoded, Ok)
    decoded = decode(Toml)(f"# before\n{encoded.value}\n# after\n")
    assert decoded == Ok(original)
    assert decoded >> encode(Toml) == encoded


@final
@record
class EmbeddedDocuments:
    json_data: json.Text[JsonValue]
    toml_data: toml.Text[TomlTable]


@given(JSON_DOCUMENTS, TOML_DOCUMENTS)
@example(None, {"": "0"})
def test_generic_embedded_documents_round_trip_through_json(
    json_data: JsonValue, toml_data: TomlTable
) -> None:
    original = EmbeddedDocuments(json_data=json_data, toml_data=toml_data)
    encoded = encode(Json(EmbeddedDocuments))(original)
    restored = encoded >> decode(Json(EmbeddedDocuments))
    assert restored == Ok(original)


def test_toml_nan_survives_a_round_trip() -> None:
    encoded = encode(Toml)({"values": [nan]})
    match restored := encoded >> decode(Toml):
        case Ok({"values": [float() as number]}):
            assert isnan(number)
        case _:
            raise AssertionError(restored)
