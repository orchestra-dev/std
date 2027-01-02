from datetime import UTC, datetime
from math import isnan, nan
from typing import Annotated, Final, Literal, assert_type, final
lazy from collections.abc import Mapping

from hypothesis import example, given, strategies

from std.codec import (
    Document,
    Json,
    JsonValue,
    Tags,
    Toml,
    TomlTable,
    TomlValue,
    Utf8,
    decode,
    encode,
    json,
    toml,
    validated,
)
from std.collections import FrozenList, FrozenOrderedDict
from std.fields import Length, Range
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed, keyed
from std.stream import Pipeline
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


@final
@record
class DatedInner:
    name: str


@final
@record
class Dated:
    at: datetime
    inner: DatedInner


def test_format_descriptions_retain_their_parsed_value_types() -> None:
    _ = assert_type(Json(Entry), Document[Entry, JsonValue])
    _ = assert_type(Toml(Entry), Document[Entry, TomlTable])
    _ = assert_type(decode(Event), Pipeline[object, Event, Malformed])
    _ = assert_type(decode(Utf8), Pipeline[bytes, str, Malformed])
    _ = assert_type(encode(Utf8), Pipeline[str, bytes, Malformed])


def test_the_decoder_only_parses_a_string_when_a_format_is_selected() -> None:
    text = Ok('{"id":3}')
    assert isinstance((text >> decode(Created) > run), Err)
    assert (
        (text >> decode(Json) >> decode(Created) > run)
        == (text >> decode(Json(Created)) > run)
        == Ok(Created(id=3))
    )


def test_utf8_refusals_locate_bytes_on_input_and_characters_on_output() -> None:
    assert (b"\xc3\xa5\xff" >> decode(Utf8) > run) == Err(
        Malformed(message="Invalid UTF-8 at byte 2")
    )
    assert ("å\ud800" >> encode(Utf8) > run) == Err(
        Malformed(message="Invalid UTF-8 at character 1")
    )


def test_json_text_refuses_an_escaped_surrogate_at_any_depth() -> None:
    refused = Err(Malformed(message="Invalid JSON string"))
    assert Json.parse('"\\ud800"') == refused
    assert Json.parse('{"held": ["\\udfff"]}') == refused


def test_json_text_reads_an_escaped_character() -> None:
    assert Json.parse('{"held": "\\u00e5"}') == Ok({"held": "å"})


def test_a_record_decodes_from_a_frozen_mapping_beside_a_native_value() -> None:
    found = validated(
        FrozenOrderedDict.of({
            "at": datetime(2026, 1, 1, tzinfo=UTC),
            "inner": FrozenOrderedDict.of({"name": "a"}),
        }),
        Dated,
    )
    assert found == Ok(
        Dated(at=datetime(2026, 1, 1, tzinfo=UTC), inner=DatedInner(name="a"))
    )


def test_the_codec_composes_with_byte_and_text_inputs() -> None:
    raw = b'{"edit":"{\\"source\\":\\"billing.py::total\\"}"}'
    decoded = raw >> decode(Utf8) >> decode(Json(Entry)) > run
    _ = assert_type(decoded, Result[Entry, Malformed])
    _ = assert_type(ENTRY.edit.source, Reference)
    assert decoded == Ok(ENTRY)


def test_a_record_with_embedded_text_round_trips() -> None:
    encoded = ENTRY >> encode(Json(Entry, tags=Tags.OMITTED)) > run
    assert encoded == Ok(
        '{"edit":"{\\"source\\":\\"billing.py::total\\",\\"target\\":null}"}'
    )
    assert (encoded >> decode(Json(Entry)) > run) == Ok(ENTRY)


def test_malformed_embedded_json_has_its_field_path() -> None:
    failure = Ok({"edit": "{"}) >> decode(Entry) > run
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_invalid_text_form_has_its_nested_field_path() -> None:
    failure = Ok({"edit": '{"source":"billing.py"}'}) >> decode(Entry) > run
    assert isinstance(failure, Err)
    assert "edit.source:" in failure.error.message
    assert "::" in failure.error.message


def test_text_form_requires_a_string() -> None:
    failure = Ok({"source": 12}) >> decode(Edit) > run
    assert isinstance(failure, Err)
    assert "source:" in failure.error.message


type EmbeddedJson = json.Text[JsonValue]


def test_generic_embedded_json_uses_the_same_parser() -> None:
    raw = '{"data":[1, true, null]}'
    assert (raw >> decode(EmbeddedJson) > run) == (raw >> decode(Json) > run)
    assert ('"[1,2]"' >> decode(Json) > run) == Ok("[1,2]")


def test_embedded_json_still_decodes_in_a_temporal_union() -> None:
    decoder = decode(json.Text[Created] | datetime)
    assert (Ok('{"id":3}') >> decoder > run) == Ok(Created(id=3))
    assert isinstance((Ok("wrong") >> decoder > run), Err)


def test_standalone_record_identity_is_resolved_in_the_requested_union() -> (
    None
):
    deleted = Deleted(id=1)
    encoded = deleted >> encode(Json(Deleted)) > run
    assert encoded == Ok('{"$type":"Deleted","id":1}')
    decoded = encoded >> decode(Json(Event)) > run
    _ = assert_type(decoded, Result[Event, Malformed])
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value, Deleted)
    assert decoded.value.id == deleted.id


def test_nested_record_identity_survives_round_trip() -> None:
    entry = EventEntry(event=Created(id=1))
    decoded = (
        entry >> encode(Json(EventEntry)) >> decode(Json(EventEntry)) > run
    )
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.event, Created)
    assert decoded.value.event.id == 1


def test_external_tag_preserves_records_with_identical_fields() -> None:
    wire = Json(json.External[Event])
    _ = assert_type(wire, Document[Event, JsonValue])
    deleted = Deleted(id=1)
    encoded = deleted >> encode(wire) > run
    assert encoded == Ok('{"Deleted":{"id":1}}')
    assert (encoded >> decode(wire) > run) == Ok(deleted)
    assert validated({"Created": {"id": 1}}, json.External[Event]) == Ok(
        Created(id=1)
    )
    assert validated(deleted, json.External[Event]) == Ok(deleted)
    assert isinstance(encoded >> decode(Json(Event)) > run, Err)


@final
@record
class History:
    previous: FrozenList[json.External[Event]]
    current: Event


def test_external_tags_are_local_to_the_declared_field() -> None:
    history = History(
        previous=FrozenList(Created(id=1), Deleted(id=2)),
        current=Deleted(id=3),
    )
    wire = Json(History)
    encoded = wire.render(history)
    assert encoded == Ok(
        '{"$type":"History","previous":[{"Created":{"id":1}},{"Deleted":{"id":2}}],"current":{"$type":"Deleted","id":3}}'
    )
    assert (encoded >> decode(wire) > run) == Ok(history)
    failure = wire.parse(
        '{"previous":[{"Deleted":{"id":true}}],"current":{"id":3}}'
    )
    assert isinstance(failure, Err)
    assert "previous[0].id" in failure.error.message


def test_external_tag_leaves_nested_record_tags_intact() -> None:
    wire = Json(json.External[EventEntry | Created])
    entry = EventEntry(event=Deleted(id=1))
    encoded = wire.render(entry)
    assert encoded == Ok('{"EventEntry":{"event":{"$type":"Deleted","id":1}}}')
    assert (encoded >> decode(wire) > run) == Ok(entry)


def test_explicit_external_tags_survive_plain_document_encoding() -> None:
    wire = Json(json.External[Ready | Waiting], tags=Tags.OMITTED)
    ready = Ready(id=1, kind="ready")
    encoded = wire.render(ready)
    assert encoded == Ok('{"Ready":{"id":1,"kind":"ready"}}')
    assert (encoded >> decode(wire) > run) == Ok(ready)
    assert isinstance(wire.parse('{"Waiting":{"id":1,"kind":"ready"}}'), Err)


def test_external_tag_selects_only_its_declared_record() -> None:
    wire = Json(json.External[Event | Ready])
    assert wire.parse('{"Ready":{"id":1,"kind":"ready"}}') == Ok(
        Ready(id=1, kind="ready")
    )
    for text in (
        "{}",
        '{"id":1}',
        '{"$type":"Created","id":1}',
        '{"Created":{"id":1},"Deleted":{"id":1}}',
        '{"Unknown":{"id":1}}',
        '{"Deleted":{"$type":"Deleted","id":1}}',
        '{"Created":{"$type":"Deleted","id":1}}',
        '{"Ready":{"id":1}}',
        '{"Created":null}',
        '{"Deleted":{"id":1,"extra":2}}',
    ):
        assert isinstance(wire.parse(text), Err)


def test_external_schema_requires_distinct_record_names() -> None:
    @final
    @record
    class Deleted:
        reason: str

    collision = Json(json.External[Event | Deleted])
    failure = collision.parse('{"Deleted":{"reason":"removed"}}')
    assert isinstance(failure, Err)
    assert "distinct external tags" in failure.error.message
    assert isinstance(collision.render(Deleted(reason="removed")), Err)


def test_external_schema_requires_a_union_of_records_without_type_fields() -> (
    None
):
    @final
    @keyed({"label": "$type"})
    @record
    class Tagged:
        label: str

    text = '{"Created":{"id":1}}'
    assert isinstance(Json(json.External[Created]).parse(text), Err)
    assert isinstance(Json(json.External[Created | int]).parse(text), Err)
    assert isinstance(Json(json.External[Created | Tagged]).parse(text), Err)


def test_untagged_records_follow_the_declared_union_order() -> None:
    encoded = Deleted(id=1) >> encode(Json(Deleted, tags=Tags.OMITTED)) > run
    assert encoded == Ok('{"id":1}')
    value = encoded >> decode(Json) > run
    assert (value >> decode(Deleted) > run) == Ok(Deleted(id=1))
    assert (value >> decode(Event) > run) == Ok(Created(id=1))
    assert (value >> decode(Deleted | Created) > run) == Ok(Deleted(id=1))
    assert (value >> decode(Created | Deleted) > run) == Ok(Created(id=1))
    assert (encoded >> decode(Json(Deleted | Created)) > run) == Ok(
        Deleted(id=1)
    )


def test_nested_record_unions_keep_their_own_order() -> None:
    text = '[{"id":1}]'
    first = Json(FrozenList[Created | Deleted])
    second = Json(FrozenList[Deleted | Created])
    assert first.parse(text) == Ok(FrozenList(Created(id=1)))
    assert second.parse(text) == Ok(FrozenList(Deleted(id=1)))
    assert first.parse(text) == Ok(FrozenList(Created(id=1)))


@final
@record
class Reserved:
    id: Annotated[int, Range(least=1, most=10)]


type Identifier = Reserved | Created


def test_untagged_records_must_pass_every_constraint_before_selection() -> None:
    assert validated({"id": 1}, Identifier) == Ok(Reserved(id=1))
    assert validated({"id": 11}, Identifier) == Ok(Created(id=11))
    assert isinstance(validated({"id": True}, Identifier), Err)
    assert isinstance(validated({"id": 1, "extra": True}, Identifier), Err)
    assert isinstance(
        validated({"$type": "Reserved", "id": 11}, Identifier), Err
    )
    assert isinstance(validated({"$type": "Other", "id": 1}, Identifier), Err)


def test_a_partial_record_can_shadow_a_later_detailed_record() -> None:
    @final
    @record(unknown="ignore")
    class Summary:
        id: int

    data = {"id": 1, "kind": "ready"}
    ready = Ready(id=1, kind="ready")
    assert validated(data, Created | Ready) == Ok(ready)
    assert validated(data, Ready | Summary) == Ok(ready)
    assert validated(data, Summary | Ready) == Ok(Summary(id=1))
    assert validated({"$type": "Ready", **data}, Summary | Ready) == Ok(ready)


def test_untagged_records_keep_their_order_among_scalar_members() -> None:
    decoder = decode(Created | Deleted | int | None)
    data = Ok({"id": 1})
    assert (data >> decoder > run) == Ok(Created(id=1))
    assert (data >> decode(Deleted | Created | int | None) > run) == Ok(
        Deleted(id=1)
    )
    assert (1 >> decoder > run) == Ok(1)
    assert (None >> decoder > run) == Ok(None)


def test_foreign_literal_tags_use_the_declared_wire_key() -> None:
    @final
    @keyed({"action": "eventType"})
    @record
    class Add:
        action: Literal["added"]
        id: int

    @final
    @keyed({"action": "eventType"})
    @record
    class Remove:
        action: Literal["removed"]
        id: int

    events = Json(Add | Remove)
    removed = Remove(action="removed", id=1)
    wire = '{"eventType":"removed","id":1}'
    assert events.render(removed) == Ok(wire)
    assert events.parse(wire) == Ok(removed)
    assert isinstance(events.parse('{"eventType":"changed","id":1}'), Err)
    assert isinstance(events.parse('{"eventType":"removed","id":false}'), Err)


def test_a_union_uses_its_existing_literal_discriminator() -> None:
    entry = StatusEntry(status=Waiting(id=1, kind="waiting"))
    encoded = entry >> encode(Json(StatusEntry)) > run
    assert encoded == Ok(
        '{"$type":"StatusEntry","status":{"id":1,"kind":"waiting"}}'
    )
    decoded = encoded >> decode(Json(StatusEntry)) > run
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.status, Waiting)
    assert decoded.value.status.id == 1
    ready = (
        Ok({"status": {"id": 2, "kind": "ready"}}) >> decode(StatusEntry) > run
    )
    assert isinstance(ready, Ok)
    assert isinstance(ready.value.status, Ready)
    assert ready.value.status.id == 2


def test_native_timestamp_requires_its_own_type() -> None:
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    assert (Ok(timestamp) >> decode(datetime) > run) == Ok(timestamp)
    assert isinstance((Ok(timestamp) >> decode(str) > run), Err)


def test_frozen_mapping_obeys_the_json_mapping_contract() -> None:
    assert (
        Ok(FrozenOrderedDict.of({"count": 1})) >> decode(Mapping[str, int])
        > run
    ) == Ok({"count": 1})


def test_literals_preserve_exact_types() -> None:
    boolean = True
    assert isinstance((boolean >> decode(Literal[1]) > run), Err)
    assert isinstance((1.0 >> decode(Literal[1]) > run), Err)


def test_toml_reads_and_writes_through_the_codec() -> None:
    wire = Created(id=1) >> encode(Toml(Created)) > run
    assert wire == Ok("id = 1\n")
    assert ("id = 1\n" >> decode(Toml(Created)) > run) == Ok(Created(id=1))


def test_text_form_round_trips_through_toml() -> None:
    sample = 'source = "billing.py::total"\n'
    assert (Edit(source=REFERENCE) >> encode(Toml(Edit)) > run) == Ok(sample)
    assert (sample >> decode(Toml(Edit)) > run) == Ok(Edit(source=REFERENCE))


def test_record_union_round_trips_through_toml() -> None:
    entry = EventEntry(event=Deleted(id=1))
    encoded = entry >> encode(Toml(EventEntry)) > run
    assert isinstance(encoded, Ok)
    assert (encoded >> decode(Toml(EventEntry)) > run) == Ok(entry)


def test_embedded_record_union_round_trips_through_toml() -> None:
    entry = EmbeddedEvent(event=Deleted(id=1))
    encoded = entry >> encode(Toml(EmbeddedEvent)) > run
    assert isinstance(encoded, Ok)
    decoded = encoded >> decode(Toml(EmbeddedEvent)) > run
    assert isinstance(decoded, Ok)
    assert decoded.value.event == Deleted(id=1)


def test_toml_text_is_a_typed_field_in_a_json_document() -> None:
    original = TomlEntry(edit=Edit(source=REFERENCE))
    wire = Ok(original) >> encode(Json(TomlEntry)) > run
    _ = assert_type(wire, Result[str, Malformed])
    parsed = wire >> decode(Json) > run
    _ = assert_type(parsed, Result[JsonValue, Malformed])
    decoded = parsed >> decode(TomlEntry) > run
    assert decoded == Ok(original)
    assert isinstance(decoded, Ok)
    _ = assert_type(decoded.value.edit, Edit)


def test_invalid_toml_text_reports_its_field_path() -> None:
    failure = Ok({"edit": "source = ["}) >> decode(TomlEntry) > run
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_raw_json_pair_preserves_a_document_value() -> None:
    document = FrozenOrderedDict.of({"ids": FrozenList(1, 2)})
    wire = Ok(document) >> encode(Json) > run
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> decode(Json) > run
    _ = assert_type(decoded, Result[JsonValue, Malformed])
    assert decoded == Ok({"ids": [1, 2]})


def test_raw_toml_pair_preserves_a_table_with_native_dates() -> None:
    date = datetime(2026, 1, 1, tzinfo=UTC)
    table = FrozenOrderedDict.of({"created": date})
    wire = Ok(table) >> encode(Toml) > run
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> decode(Toml) > run
    _ = assert_type(decoded, Result[TomlTable, Malformed])
    assert decoded == Ok(table)


def test_inline_constraints_apply_after_decoding_embedded_json() -> None:
    @final
    @record
    class Inline:
        value: json.Text[Annotated[str, Length(least=5)]]

    failure = Ok({"value": '"ab"'}) >> decode(Inline) > run
    assert isinstance(failure, Err)
    assert "value:" in failure.error.message
    assert "at least 5" in failure.error.message
    assert (Ok({"value": '"abcde"'}) >> decode(Inline) > run) == Ok(
        Inline(value="abcde")
    )


def test_toml_refuses_a_null_field_that_omission_would_change() -> None:
    @final
    @record
    class Row:
        name: str | None = "unnamed"

    assert isinstance((Row(name=None) >> encode(Toml(Row)) > run), Err)
    assert (Row(name="named") >> encode(Toml(Row)) > run) == Ok(
        'name = "named"\n'
    )


def _json_children(
    items: strategies.SearchStrategy[JsonValue],
    /,
) -> strategies.SearchStrategy[JsonValue]:
    return strategies.lists(items, max_size=4) | strategies.dictionaries(
        TEXT, items, max_size=4
    )


def _toml_children(
    items: strategies.SearchStrategy[TomlValue],
    /,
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
    encoded = Ok(original) >> encode(Json) > run
    assert isinstance(encoded, Ok)
    decoded = f"  \n{encoded.value}\t " >> decode(Json) > run
    assert decoded == Ok(original)
    assert (decoded >> encode(Json) > run) == encoded


@given(TOML_DOCUMENTS)
def test_toml_pair_round_trips_and_normalizes_comments(
    original: TomlTable,
) -> None:
    encoded = Ok(original) >> encode(Toml) > run
    assert isinstance(encoded, Ok)
    decoded = f"# before\n{encoded.value}\n# after\n" >> decode(Toml) > run
    assert decoded == Ok(original)
    assert (decoded >> encode(Toml) > run) == encoded


@final
@record
class EmbeddedDocuments:
    json_data: json.Text[JsonValue]
    toml_data: toml.Text[TomlTable]


@given(JSON_DOCUMENTS, TOML_DOCUMENTS)
@example(None, {"": "0"})
def test_generic_embedded_documents_round_trip_through_json(
    json_data: JsonValue,
    toml_data: TomlTable,
) -> None:
    original = EmbeddedDocuments(json_data=json_data, toml_data=toml_data)
    restored = (
        original
        >> encode(Json(EmbeddedDocuments))
        >> decode(Json(EmbeddedDocuments))
        > run
    )
    assert restored == Ok(original)


def test_toml_nan_survives_a_round_trip() -> None:
    match restored := (
        Ok({"values": [nan]}) >> encode(Toml) >> decode(Toml) > run
    ):
        case Ok({"values": [float() as number]}):
            assert isnan(number)
        case _:
            raise AssertionError(restored)


def test_a_record_refuses_another_tag_before_it_reads_its_fields() -> None:
    assert Json(Created).parse('{"$type":"Created","id":3}') == Ok(
        Created(id=3)
    )
    assert Json(Created).parse('{"$type":"Deleted","id":"x"}') == Err(
        Malformed(
            message="Invalid JSON for Created: expected record tag Created"
        )
    )


def test_a_refused_tag_hides_only_the_refusals_inside_its_record() -> None:
    found = validated(
        {
            "held": [
                {"$type": "Created", "id": 1},
                {"$type": "Deleted", "id": "x", "more": 1},
                {"id": "y"},
            ]
        },
        dict[str, FrozenList[Created]],
    )
    assert found == Err(
        Malformed(
            message="Invalid data for dict: held[1]: expected record tag Created; held[2].id: expected a valid integer"
        )
    )
